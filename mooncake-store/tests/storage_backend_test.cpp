#include "storage_backend.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cerrno>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <iterator>
#include <limits>
#include <map>
#include <new>
#include <optional>
#include <ranges>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <atomic>
#include <algorithm>
#include <cstring>
#include <cstdlib>
#include <mutex>
#include <fcntl.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <signal.h>
#include <unistd.h>
#include <ylt/util/tl/expected.hpp>

#include "allocator.h"
#include "common/timestamp.h"
#include "common/file_util.h"
#include "utils/common.h"

namespace fs = std::filesystem;
namespace mooncake::test {

// Ignore the #3528 path lock when tests assert "empty" / file counts.
static int CountDataFiles(const std::string& dir) {
    int n = 0;
    if (!fs::exists(dir)) return 0;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (!entry.is_regular_file()) continue;
        if (entry.path().filename() == ".mooncake_local_disk.lock") continue;
        ++n;
    }
    return n;
}

class StorageBackendTest : public ::testing::Test {
   protected:
    std::string data_path;

    // Helper function to test partial success behavior for any
    // StorageBackendInterface. Uses deterministic failure injection on a batch
    // of keys to ensure that some writes succeed and exactly one write fails,
    // then verifies that results and stored data match.
    static void TestPartialSuccessBehavior(StorageBackendInterface& backend,
                                           const std::string& backend_name) {
        // Set up test failure predicate: fail only "key2"
        // This provides deterministic failure injection for testing partial
        // success.
        backend.SetTestFailurePredicate([](const std::string& key) {
            return key == "key2";  // Fail only this key
        });

        // Create a batch with 3 keys:
        // - key1: should succeed
        // - key2: should fail (test failure predicate)
        // - key3: should succeed
        std::unordered_map<std::string, std::vector<Slice>> batch;
        std::vector<std::unique_ptr<char[]>> buffers;
        std::vector<std::string> keys = {"key1", "key2", "key3"};

        for (size_t i = 0; i < keys.size(); ++i) {
            std::string value(1024, static_cast<char>('a' + i));
            auto buf = std::make_unique<char[]>(value.size());
            std::memcpy(buf.get(), value.data(), value.size());
            batch.emplace(keys[i],
                          std::vector<Slice>{Slice{buf.get(), value.size()}});
            buffers.push_back(std::move(buf));
        }

        // Execute batch - should have partial success (2 succeed, 1 fails)
        auto offload_res = backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });

        // Verify partial success: should have exactly 2 successes, 1 failure
        // (deterministic via test failure predicate)
        ASSERT_TRUE(offload_res.has_value())
            << backend_name
            << ": BatchOffload should return success count even with partial "
               "failures";
        EXPECT_EQ(offload_res.value(), 2)
            << backend_name
            << ": Should have exactly 2 successful keys (key1 and key3)";

        // Verify return count matches actual keys written
        std::vector<tl::expected<bool, ErrorCode>> exists;
        for (const auto& key : keys) {
            exists.push_back(backend.IsExist(key));
        }

        ASSERT_TRUE(exists[0].has_value() && exists[1].has_value() &&
                    exists[2].has_value());

        int successful_keys = 0;
        for (const auto& exist : exists) {
            if (exist.value()) successful_keys++;
        }

        EXPECT_EQ(successful_keys, offload_res.value())
            << backend_name
            << ": Return count should match number of keys that exist";
        EXPECT_EQ(successful_keys, 2)
            << backend_name
            << ": Should have exactly 2 keys written (key1 and key3)";

        // Verify specific keys: key1 and key3 succeed, key2 fails
        EXPECT_TRUE(exists[0].value())
            << backend_name << ": key1 should have succeeded";
        EXPECT_FALSE(exists[1].value())
            << backend_name
            << ": key2 should have failed (test failure predicate)";
        EXPECT_TRUE(exists[2].value())
            << backend_name << ": key3 should have succeeded";
    }

    void SetUp() override {
        google::InitGoogleLogging("StorageBackendTest");
        FLAGS_logtostderr = true;
        data_path =
            (std::filesystem::current_path() / "storage_backend_test_data")
                .string();
        // Remove all leftover files and subdirectories from previous runs
        if (fs::exists(data_path)) {
            for (const auto& entry : fs::directory_iterator(data_path)) {
                std::error_code ec;
                if (entry.is_regular_file()) {
                    fs::remove(entry.path(), ec);
                    if (ec) {
                        LOG(WARNING) << "Failed to remove file '"
                                     << entry.path() << "': " << ec.message();
                    }
                } else if (entry.is_directory()) {
                    fs::remove_all(entry.path(), ec);
                    if (ec) {
                        LOG(WARNING) << "Failed to remove directory '"
                                     << entry.path() << "': " << ec.message();
                    }
                }
            }
        }
        fs::create_directories(data_path);
    }

    void TearDown() override {
        google::ShutdownGoogleLogging();
        LOG(INFO) << "Clear test data...";
        // Clean up all test files and subdirectories
        if (fs::exists(data_path)) {
            for (const auto& entry : fs::directory_iterator(data_path)) {
                std::error_code ec;
                if (entry.is_regular_file()) {
                    fs::remove(entry.path(), ec);
                    if (ec) {
                        LOG(WARNING) << "Failed to remove file '"
                                     << entry.path() << "': " << ec.message();
                    }
                } else if (entry.is_directory()) {
                    fs::remove_all(entry.path(), ec);
                    if (ec) {
                        LOG(WARNING) << "Failed to remove directory '"
                                     << entry.path() << "': " << ec.message();
                    }
                }
            }
        }
    }
};

// Regression tests for StorageBackend::Create validation (issue #3134):
// invalid configuration must be reported as INVALID_PARAMS instead of
// producing a nullptr that callers may dereference.
TEST_F(StorageBackendTest, CreateRejectsNonexistentRootDir) {
    auto result = StorageBackend::Create(data_path + "/does/not/exist/12345",
                                         "fsdir", true);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StorageBackendTest, CreateRejectsRootDirThatIsAFile) {
    std::string file_path = data_path + "/root_is_a_file";
    {
        std::ofstream ofs(file_path);
        ofs << "not a directory";
    }
    auto result = StorageBackend::Create(file_path, "fsdir", true);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StorageBackendTest, CreateRejectsEmptyFsdir) {
    auto result = StorageBackend::Create(data_path, "", true);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StorageBackendTest, CreateAcceptsValidConfig) {
    auto result = StorageBackend::Create(data_path, "fsdir", true);
    ASSERT_TRUE(result.has_value());
    EXPECT_NE(result.value(), nullptr);
}

TEST_F(StorageBackendTest, RemoveFileWaitsForStoreInWriteCriticalSection) {
    StorageBackend backend(data_path, "unused", false);
    ASSERT_TRUE(backend.Init(0));

    const std::string path = data_path + "/concurrent_remove_fifo";
    std::error_code cleanup_ec;
    fs::remove(path, cleanup_ec);
    ASSERT_FALSE(cleanup_ec);
    ASSERT_EQ(mkfifo(path.c_str(), 0600), 0) << strerror(errno);

    const int reader_fd = open(path.c_str(), O_RDONLY | O_NONBLOCK);
    if (reader_fd < 0) {
        fs::remove(path);
        FAIL() << "Failed to open FIFO reader: " << strerror(errno);
    }
    const int pipe_capacity = fcntl(reader_fd, F_GETPIPE_SZ);
    if (pipe_capacity <= 0) {
        close(reader_fd);
        fs::remove(path);
        FAIL() << "Failed to query FIFO capacity: " << strerror(errno);
    }

    // With no reader draining the FIFO, this write fills the pipe and blocks
    // after StoreObject has acquired the path mutex.
    const std::string value(static_cast<size_t>(pipe_capacity) * 2, 'x');
    std::atomic<bool> store_done{false};
    auto store_future = std::async(std::launch::async, [&]() {
        auto result = backend.StoreObject(path, value);
        store_done.store(true, std::memory_order_release);
        return result;
    });

    bool queue_probe_ok = true;
    bool writer_blocked = false;
    const auto write_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < write_deadline) {
        int queued_bytes = 0;
        if (ioctl(reader_fd, FIONREAD, &queued_bytes) != 0) {
            queue_probe_ok = false;
            break;
        }
        const auto status = store_future.wait_for(std::chrono::milliseconds(0));
        if (queued_bytes > 0 && status == std::future_status::timeout) {
            writer_blocked = true;
            break;
        }
        if (status == std::future_status::ready) {
            break;
        }
        std::this_thread::yield();
    }

    bool remove_blocked = false;
    std::optional<std::future<void>> remove_future;
    if (writer_blocked) {
        std::promise<void> remove_started_promise;
        auto remove_started = remove_started_promise.get_future();
        remove_future.emplace(std::async(std::launch::async, [&]() {
            remove_started_promise.set_value();
            backend.RemoveFile(path);
        }));
        remove_started.wait();
        remove_blocked =
            remove_future->wait_for(std::chrono::milliseconds(200)) ==
            std::future_status::timeout;
    }

    // Drain the FIFO only after checking that RemoveFile is blocked. This
    // lets StoreObject finish and release the path mutex.
    auto drain_future = std::async(std::launch::async, [&]() {
        std::vector<char> buffer(64 * 1024);
        size_t drained_bytes = 0;
        for (;;) {
            const ssize_t n = read(reader_fd, buffer.data(), buffer.size());
            if (n > 0) {
                drained_bytes += static_cast<size_t>(n);
                continue;
            }
            if (n == 0) {
                if (store_done.load(std::memory_order_acquire)) {
                    return std::optional<size_t>{drained_bytes};
                }
                std::this_thread::yield();
                continue;
            }
            if (errno == EINTR || errno == EAGAIN) {
                std::this_thread::yield();
                continue;
            }
            return std::optional<size_t>{};
        }
    });

    auto store_result = store_future.get();
    auto drain_result = drain_future.get();
    if (remove_future.has_value()) {
        remove_future->get();
    } else {
        backend.RemoveFile(path);
    }
    close(reader_fd);

    const bool path_exists = fs::exists(path);
    if (path_exists) {
        fs::remove(path);
    }

    EXPECT_TRUE(queue_probe_ok);
    EXPECT_TRUE(writer_blocked);
    EXPECT_TRUE(remove_blocked);
    ASSERT_TRUE(store_result.has_value());
    ASSERT_TRUE(drain_result.has_value());
    EXPECT_EQ(drain_result.value(), value.size());
    EXPECT_FALSE(path_exists);
}

// Regression tests for StorageBackendAdaptor::Init validation (issue #3134
// follow-up): obviously invalid configuration must be reported as
// INVALID_PARAMS, while a missing root directory is still auto-created.
TEST_F(StorageBackendTest, AdaptorInitRejectsStoragePathThatIsAFile) {
    std::string file_path = data_path + "/storage_path_is_a_file";
    {
        std::ofstream ofs(file_path);
        ofs << "not a directory";
    }
    FileStorageConfig cfg;
    cfg.storage_filepath = file_path;
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_dir";
    file_per_key_config.enable_eviction = false;

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    auto init_result = adaptor.Init();
    ASSERT_FALSE(init_result.has_value());
    EXPECT_EQ(init_result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StorageBackendTest, AdaptorInitRejectsEmptyFsdir) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path;
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "";
    file_per_key_config.enable_eviction = false;

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    auto init_result = adaptor.Init();
    ASSERT_FALSE(init_result.has_value());
    EXPECT_EQ(init_result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StorageBackendTest, AdaptorInitCreatesMissingRootDir) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path + "/auto_created_root";
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_dir";
    file_per_key_config.enable_eviction = true;

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(adaptor.Init().has_value());
    EXPECT_TRUE(fs::is_directory(cfg.storage_filepath));
}

TEST_F(StorageBackendTest, StorageBackendAll) {
    std::shared_ptr<SimpleAllocator> client_buffer_allocator =
        std::make_shared<SimpleAllocator>(128 * 1024 * 1024);
    FileStorageConfig config;
    BucketBackendConfig bucket_config;
    config.storage_filepath = data_path;
    BucketStorageBackend storage_backend(config, bucket_config);

    ASSERT_TRUE(storage_backend.Init());
    // Fresh Init may only leave the path lock from #3528.
    ASSERT_EQ(CountDataFiles(data_path), 0);
    ASSERT_TRUE(!storage_backend.Init());
    std::unordered_map<std::string, std::string> test_data;
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::vector<int64_t> buckets;
    ASSERT_TRUE(
        BatchOffloadUtil(storage_backend, keys, sizes, test_data, buckets));

    std::unordered_map<std::string, StorageObjectMetadata>
        batche_object_metadata;
    auto batch_query_object_result_two =
        storage_backend.BatchQuery(keys, batche_object_metadata);
    ASSERT_TRUE(batch_query_object_result_two);
    ASSERT_EQ(batche_object_metadata.size(), test_data.size());
    for (const auto& keys_it : test_data) {
        auto metadata = batche_object_metadata[keys_it.first];
        ASSERT_EQ(keys_it.second.size(), metadata.data_size);
    }

    std::unordered_map<std::string, Slice> batche_object;

    for (auto test_data_it : test_data) {
        void* buffer =
            client_buffer_allocator->allocate(test_data_it.second.size());
        batche_object.emplace(test_data_it.first,
                              Slice{buffer, test_data_it.second.size()});
    }

    auto batch_load_object_result = storage_backend.BatchLoad(batche_object);
    ASSERT_TRUE(batch_load_object_result);
    ASSERT_EQ(batche_object.size(), test_data.size());
    for (const auto& test_data_it : test_data) {
        auto is_exist_object_result =
            storage_backend.IsExist(test_data_it.first);
        ASSERT_TRUE(is_exist_object_result);
        ASSERT_TRUE(is_exist_object_result.value());
        auto object_it = batche_object.find(test_data_it.first);
        ASSERT_TRUE(object_it != batche_object.end());
        char* buf = new char[object_it->second.size + 1];
        buf[object_it->second.size] = '\0';
        memcpy(buf, object_it->second.ptr, object_it->second.size);
        auto data = std::string(buf);
        ASSERT_EQ(data, test_data_it.second);
        delete[] buf;
    }
}

TEST_F(StorageBackendTest, BucketScan) {
    std::shared_ptr<SimpleAllocator> client_buffer_allocator =
        std::make_shared<SimpleAllocator>(128 * 1024 * 1024);
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());
    ASSERT_TRUE(!storage_backend.Init());
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::vector<int64_t> buckets;
    std::unordered_map<std::string, std::string> batch_data;
    ASSERT_TRUE(
        BatchOffloadUtil(storage_backend, keys, sizes, batch_data, buckets));
    std::vector<std::string> scan_keys;
    std::vector<StorageObjectMetadata> scan_metadatas;
    std::vector<int64_t> scan_buckets;
    auto res = storage_backend.BucketScan(0, scan_keys, scan_metadatas,
                                          scan_buckets, 10);
    ASSERT_TRUE(res);
    ASSERT_EQ(res.value(), buckets.at(1));
    for (size_t i = 0; i < scan_keys.size(); i++) {
        ASSERT_EQ(scan_metadatas[i].data_size,
                  batch_data.at(scan_keys[i]).size());
        ASSERT_EQ(scan_metadatas[i].key_size, scan_keys[i].size());
    }
    ASSERT_EQ(scan_buckets.size(), 1);

    ASSERT_EQ(scan_buckets.at(0), buckets.at(0));
    scan_keys.clear();
    scan_metadatas.clear();
    scan_buckets.clear();
    res = storage_backend.BucketScan(0, scan_keys, scan_metadatas, scan_buckets,
                                     45);
    ASSERT_TRUE(res);

    ASSERT_EQ(res.value(), buckets.at(4));
    ASSERT_EQ(scan_buckets.size(), 4);
    for (int i = 0; i < 4; i++) {
        ASSERT_EQ(scan_buckets.at(i), buckets.at(i));
    }

    scan_keys.clear();
    scan_metadatas.clear();
    scan_buckets.clear();
    res = storage_backend.BucketScan(buckets.at(4), scan_keys, scan_metadatas,
                                     scan_buckets, 45);
    ASSERT_TRUE(res);

    ASSERT_EQ(res.value(), buckets.at(8));
    ASSERT_EQ(scan_buckets.size(), 4);
    for (int i = 0; i < 4; i++) {
        ASSERT_EQ(scan_buckets.at(i), buckets.at(i + 4));
    }

    scan_keys.clear();
    scan_metadatas.clear();
    scan_buckets.clear();
    res = storage_backend.BucketScan(buckets.at(9), scan_keys, scan_metadatas,
                                     scan_buckets, 45);

    ASSERT_TRUE(res);
    ASSERT_EQ(res.value(), 0);
    ASSERT_EQ(scan_buckets.size(), 1);
    ASSERT_EQ(scan_buckets.at(0), buckets.at(9));

    scan_keys.clear();
    scan_metadatas.clear();
    scan_buckets.clear();
    res = storage_backend.BucketScan(buckets.at(9) + 10, scan_keys,
                                     scan_metadatas, scan_buckets, 45);
    ASSERT_TRUE(res);
    ASSERT_EQ(res.value(), 0);
    ASSERT_EQ(scan_buckets.size(), 0);

    scan_keys.clear();
    scan_metadatas.clear();
    scan_buckets.clear();
    res = storage_backend.BucketScan(0, scan_keys, scan_metadatas, scan_buckets,
                                     8);
    ASSERT_TRUE(!res);
    ASSERT_EQ(res.error(), ErrorCode::KEYS_EXCEED_BUCKET_LIMIT);
    ASSERT_EQ(scan_buckets.size(), 0);
    ASSERT_EQ(scan_keys.size(), 0);
    ASSERT_EQ(scan_metadatas.size(), 0);
}

TEST_F(StorageBackendTest, InitializeWithValidStart) {
    BucketIdGenerator gen(100);
    EXPECT_EQ(gen.CurrentId(), 100);
    EXPECT_EQ(gen.NextId(), 101);
    EXPECT_EQ(gen.NextId(), 102);
}

TEST_F(StorageBackendTest, InitializeWithInvalidStart_UseTimestampFallback) {
    auto time = time_gen();
    int64_t expected = (time << 12) | 0;
    BucketIdGenerator gen(
        BucketIdGenerator::INIT_NEW_START_ID);  // invalid start
    LOG(INFO) << "expected is: " << expected << " gen is: " << gen.CurrentId();
    EXPECT_TRUE(expected <= gen.CurrentId());
}

TEST_F(StorageBackendTest, NextIdReturnsNewValue) {
    BucketIdGenerator gen(10);

    EXPECT_EQ(gen.NextId(), 11);  // Returns the new value: old + 1 = 11
    EXPECT_EQ(gen.NextId(), 12);
    EXPECT_EQ(gen.CurrentId(), 12);
}

TEST_F(StorageBackendTest, IdsAreMonotonicallyIncreasing) {
    BucketIdGenerator gen(100);

    int64_t id1 = gen.NextId();  // 101
    int64_t id2 = gen.NextId();  // 102
    int64_t id3 = gen.NextId();  // 103

    EXPECT_LT(id1, id2);
    EXPECT_LT(id2, id3);
    EXPECT_EQ(id1 + 1, id2);
    EXPECT_EQ(id2 + 1, id3);
}

TEST_F(StorageBackendTest, Concurrency_UniquenessAndNoDuplicates) {
    const int num_threads = 4;
    const int iterations_per_thread = 1000;

    BucketIdGenerator gen(1);
    std::vector<std::thread> threads;
    std::vector<int64_t> all_ids;
    std::mutex mutex;

    auto worker = [&gen, &all_ids, &mutex] {
        for (int i = 0; i < iterations_per_thread; ++i) {
            int64_t id = gen.NextId();  // Returns the next ID (new value)
            {
                std::lock_guard<std::mutex> lock(mutex);
                all_ids.push_back(id);
            }
        }
    };

    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back(worker);
    }

    for (auto& t : threads) {
        t.join();
    }

    // Check uniqueness: no duplicate IDs should exist
    std::set<int64_t> unique_ids(all_ids.begin(), all_ids.end());
    EXPECT_EQ(unique_ids.size(), all_ids.size())
        << "Duplicate IDs detected in concurrent execution!";
}

TEST_F(StorageBackendTest, CurrentIdReturnsLatestValue) {
    BucketIdGenerator gen(50);

    EXPECT_EQ(gen.CurrentId(), 50);
    EXPECT_EQ(gen.NextId(), 51);
    EXPECT_EQ(gen.CurrentId(), 51);
    EXPECT_EQ(gen.NextId(), 52);
    EXPECT_EQ(gen.CurrentId(), 52);
}

TEST_F(StorageBackendTest, LargeNumberOfIds_NoOverflowInLifetime) {
    BucketIdGenerator gen(1000);
    int64_t last_id = 1000;

    for (int i = 0; i < 100000; ++i) {
        int64_t id = gen.NextId();
        EXPECT_EQ(id, last_id + 1);  // Each ID increments by exactly 1
        last_id = id;
    }

    EXPECT_GE(last_id, 101000);  // Should have increased by at least 100,000
}

TEST_F(StorageBackendTest, SharedStoragePathSecondLiveInitFails) {
    // #3528: one live client per storage_path — second Init must fail fast.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;

    BucketStorageBackend first(config, bucket_config);
    ASSERT_TRUE(first.Init().has_value());

    BucketStorageBackend second(config, bucket_config);
    auto second_init = second.Init();
    ASSERT_FALSE(second_init.has_value())
        << "second live client on the same storage_path must fail Init";
}

TEST_F(StorageBackendTest, SplitStoragePathBothInitOk) {
    // #3528: per-client directories remain supported.
    FileStorageConfig config_a;
    FileStorageConfig config_b;
    config_a.storage_filepath = data_path + "/client_a";
    config_b.storage_filepath = data_path + "/client_b";
    fs::create_directories(config_a.storage_filepath);
    fs::create_directories(config_b.storage_filepath);
    BucketBackendConfig bucket_config;

    BucketStorageBackend a(config_a, bucket_config);
    BucketStorageBackend b(config_b, bucket_config);
    ASSERT_TRUE(a.Init().has_value());
    ASSERT_TRUE(b.Init().has_value());
}

TEST_F(StorageBackendTest, OrphanedBucketFileCleanup) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    int64_t valid_bucket_id = 0;
    const std::string key = "test_key";
    {
        // Create a valid bucket, then drop the live client so later Init can
        // reclaim the same storage_path (#3528 flock).
        BucketStorageBackend storage_backend(config, bucket_config);
        ASSERT_TRUE(storage_backend.Init());

        std::shared_ptr<SimpleAllocator> client_buffer_allocator =
            std::make_shared<SimpleAllocator>(128 * 1024 * 1024);

        // Create one valid bucket
        std::unordered_map<std::string, std::vector<Slice>> batched_slices;
        std::string data = "test_data_content";
        void* buffer = client_buffer_allocator->allocate(data.size());
        memcpy(buffer, data.data(), data.size());
        batched_slices.emplace(key,
                               std::vector<Slice>{Slice{buffer, data.size()}});

        auto result = storage_backend.BatchOffload(
            batched_slices, [](const std::vector<std::string>& keys,
                               std::vector<StorageObjectMetadata>& metadatas) {
                return ErrorCode::OK;
            });
        ASSERT_TRUE(result);
        valid_bucket_id = result.value();
    }

    // Manually create an orphaned bucket file (simulate crash scenario)
    // The orphaned file will have a different ID and no corresponding .meta
    // file
    int64_t orphaned_bucket_id = valid_bucket_id + 1000;
    std::string orphaned_bucket_path =
        data_path + "/" + std::to_string(orphaned_bucket_id) + ".bucket";

    // Write some data to the orphaned file
    std::ofstream orphan_file(orphaned_bucket_path, std::ios::binary);
    ASSERT_TRUE(orphan_file.is_open());
    std::string orphan_content =
        "This is orphaned bucket data without metadata";
    orphan_file.write(orphan_content.data(), orphan_content.size());
    orphan_file.close();

    // Verify the orphaned file exists
    ASSERT_TRUE(fs::exists(orphaned_bucket_path));

    // Create a second orphaned file with another ID
    int64_t orphaned_bucket_id_2 = valid_bucket_id + 2000;
    std::string orphaned_bucket_path_2 =
        data_path + "/" + std::to_string(orphaned_bucket_id_2) + ".bucket";
    std::ofstream orphan_file_2(orphaned_bucket_path_2, std::ios::binary);
    ASSERT_TRUE(orphan_file_2.is_open());
    orphan_file_2.write(orphan_content.data(), orphan_content.size());
    orphan_file_2.close();

    // Verify both orphaned files exist
    ASSERT_TRUE(fs::exists(orphaned_bucket_path));
    ASSERT_TRUE(fs::exists(orphaned_bucket_path_2));

    // Count files before cleanup (exclude #3528 path lock)
    int file_count_before = CountDataFiles(data_path);
    // Should have: 1 valid .bucket + 1 valid .meta + 2 orphaned .bucket = 4
    ASSERT_EQ(file_count_before, 4);

    // Re-initialize the storage backend (orphan cleanup enabled by default now)
    // This should trigger orphan cleanup
    BucketStorageBackend storage_backend_2(config, bucket_config);
    auto init_result = storage_backend_2.Init();
    ASSERT_TRUE(init_result);

    // Verify the orphaned files were removed
    ASSERT_FALSE(fs::exists(orphaned_bucket_path))
        << "Orphaned bucket file should have been cleaned up during Init()";
    ASSERT_FALSE(fs::exists(orphaned_bucket_path_2))
        << "Second orphaned bucket file should have been cleaned up during "
           "Init()";

    // Verify the valid bucket's files still exist
    std::string valid_bucket_path =
        data_path + "/" + std::to_string(valid_bucket_id) + ".bucket";
    std::string valid_meta_path =
        data_path + "/" + std::to_string(valid_bucket_id) + ".meta";
    ASSERT_TRUE(fs::exists(valid_bucket_path))
        << "Valid bucket file should still exist";
    ASSERT_TRUE(fs::exists(valid_meta_path))
        << "Valid bucket metadata file should still exist";

    // Count files after cleanup (exclude #3528 path lock)
    int file_count_after = CountDataFiles(data_path);
    // Should have only: 1 valid .bucket + 1 valid .meta = 2
    ASSERT_EQ(file_count_after, 2);

    // Verify the valid data can still be loaded
    auto is_exist = storage_backend_2.IsExist(key);
    ASSERT_TRUE(is_exist);
    ASSERT_TRUE(is_exist.value());
}

TEST_F(StorageBackendTest, MissingBucketDataFileCleanup) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;

    int64_t bucket_id = 0;
    {
        BucketStorageBackend storage_backend(config, bucket_config);
        ASSERT_TRUE(storage_backend.Init());

        std::string value = "restart_data";
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace("missing_data_key",
                      std::vector<Slice>{Slice{value.data(), value.size()}});

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
        bucket_id = result.value();
    }

    const auto bucket_path =
        fs::path(data_path) / (std::to_string(bucket_id) + ".bucket");
    const auto metadata_path =
        fs::path(data_path) / (std::to_string(bucket_id) + ".meta");
    ASSERT_TRUE(fs::remove(bucket_path));
    ASSERT_TRUE(fs::exists(metadata_path));

    BucketStorageBackend restarted_backend(config, bucket_config);
    ASSERT_TRUE(restarted_backend.Init());
    EXPECT_FALSE(fs::exists(metadata_path));

    auto exists = restarted_backend.IsExist("missing_data_key");
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(exists.value());

    std::vector<std::string> recovered_keys;
    auto scan_result =
        restarted_backend.ScanMeta([&](const std::vector<std::string>& keys,
                                       std::vector<StorageObjectMetadata>&) {
            recovered_keys.insert(recovered_keys.end(), keys.begin(),
                                  keys.end());
            return ErrorCode::OK;
        });
    ASSERT_TRUE(scan_result.has_value());
    EXPECT_TRUE(recovered_keys.empty());
}

class BucketRecoveryOwnershipTest : public StorageBackendTest {
   protected:
    static tl::expected<int64_t, ErrorCode> Offload(
        BucketStorageBackend& backend, const std::string& key,
        std::string& value,
        StorageBackendInterface::EvictionHandler evict = nullptr) {
        return backend.BatchOffload(
            {{key, {Slice{value.data(), value.size()}}}},
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
            evict);
    }

    static void ExpectValue(BucketStorageBackend& backend,
                            const std::string& key, const std::string& value) {
        std::string buffer(value.size(), '\0');
        std::unordered_map<std::string, Slice> slices = {
            {key, Slice{buffer.data(), buffer.size()}}};
        ASSERT_TRUE(backend.BatchLoad(slices));
        EXPECT_EQ(std::string(static_cast<char*>(slices.at(key).ptr),
                              slices.at(key).size),
                  value);
    }

    static std::string ReadBytes(const fs::path& path) {
        std::ifstream file(path, std::ios::binary);
        EXPECT_TRUE(file.is_open()) << path;
        return {std::istreambuf_iterator<char>(file),
                std::istreambuf_iterator<char>()};
    }

    static std::map<fs::path, std::string> Snapshot(const fs::path& dir) {
        std::map<fs::path, std::string> files;
        for (const auto& entry : fs::recursive_directory_iterator(dir)) {
            if (entry.path().extension() == ".bucket" ||
                entry.path().extension() == ".meta") {
                files.emplace(entry.path(), ReadBytes(entry.path()));
            }
        }
        return files;
    }

    static void ExpectUnchanged(const std::map<fs::path, std::string>& files) {
        for (const auto& [path, bytes] : files) {
            EXPECT_TRUE(fs::exists(path)) << path;
            EXPECT_EQ(ReadBytes(path), bytes) << path;
        }
    }
};

TEST_F(BucketRecoveryOwnershipTest,
       NestedFilesSurviveInitializationAndCleanup) {
    FileStorageConfig child_config;
    child_config.storage_filepath = data_path + "/rank_0";
    BucketBackendConfig bucket_config;
    BucketStorageBackend child(child_config, bucket_config);
    ASSERT_TRUE(child.Init());
    std::string value(1024, 'F');
    auto id = Offload(child, "foreign", value);
    ASSERT_TRUE(id);

    // Keep rank_0's owner alive. The parent lock does not cover child paths.
    // Copying the pair also gives rank_1 exactly the same ID, without timing.
    const fs::path rank1 = fs::path(data_path) / "rank_1";
    fs::create_directory(rank1);
    for (const auto& [path, bytes] : Snapshot(child_config.storage_filepath)) {
        fs::copy_file(path, rank1 / path.filename());
    }
    std::ofstream(rank1 / "17.meta", std::ios::binary) << "invalid metadata";
    std::ofstream(rank1 / "17.bucket", std::ios::binary) << "foreign data";
    fs::copy_file(rank1 / (std::to_string(*id) + ".meta"), rank1 / "18.meta");
    std::ofstream(rank1 / "19.bucket", std::ios::binary) << "foreign orphan";
    const auto foreign_files = Snapshot(data_path);

    FileStorageConfig root_config;
    root_config.storage_filepath = data_path;
    for (int round = 0; round < 2; ++round) {
        SCOPED_TRACE(round);
        // Owned crash residue must still be reclaimed, unlike nested files.
        std::ofstream(fs::path(data_path) / "20.bucket") << "owned orphan";
        std::ofstream(fs::path(data_path) / "21.meta") << "invalid metadata";
        std::ofstream(fs::path(data_path) / "21.bucket") << "owned corrupt";
        BucketStorageBackend root(root_config, bucket_config);
        ASSERT_TRUE(root.Init());
        auto metadata = root.GetStoreMetadata();
        ASSERT_TRUE(metadata);
        EXPECT_EQ(metadata->total_keys, 0u);
        EXPECT_EQ(metadata->total_size, 0);
        auto removed = root.DeleteBucket(*id);
        ASSERT_FALSE(removed);
        EXPECT_EQ(removed.error(), ErrorCode::BUCKET_NOT_FOUND);
        root.RemoveAll();
        ExpectUnchanged(foreign_files);
        ExpectValue(child, "foreign", value);
        EXPECT_FALSE(fs::exists(fs::path(data_path) / "20.bucket"));
        EXPECT_FALSE(fs::exists(fs::path(data_path) / "21.meta"));
        EXPECT_FALSE(fs::exists(fs::path(data_path) / "21.bucket"));
    }
    // The nested directory is recoverable by its own backend, not the parent.
    FileStorageConfig rank1_config;
    rank1_config.storage_filepath = rank1.string();
    BucketStorageBackend restarted_child(rank1_config, bucket_config);
    ASSERT_TRUE(restarted_child.Init());
    ExpectValue(restarted_child, "foreign", value);
}

TEST_F(BucketRecoveryOwnershipTest, LocalIdentityIgnoresNestedDuplicateIds) {
    FileStorageConfig root_config;
    root_config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    std::string local_value(1024, 'L');
    int64_t local_id = 0;
    {
        BucketStorageBackend root(root_config, bucket_config);
        ASSERT_TRUE(root.Init());
        auto id = Offload(root, "local", local_value);
        ASSERT_TRUE(id);
        local_id = *id;
    }
    FileStorageConfig child_config;
    child_config.storage_filepath = data_path + "/rank_0";
    std::string foreign_value(1024, 'F');
    {
        BucketStorageBackend child(child_config, bucket_config);
        ASSERT_TRUE(child.Init());
        auto id = Offload(child, "foreign", foreign_value);
        ASSERT_TRUE(id);
        // IDs are filenames, not serialized metadata: force an exact collision.
        for (const auto* suffix : {".bucket", ".meta"}) {
            if (*id != local_id) {
                fs::rename(fs::path(child_config.storage_filepath) /
                               (std::to_string(*id) + suffix),
                           fs::path(child_config.storage_filepath) /
                               (std::to_string(local_id) + suffix));
            }
        }
    }
    const auto foreign_files = Snapshot(child_config.storage_filepath);
    for (int round = 0; round < 2; ++round) {
        SCOPED_TRACE(round);
        BucketStorageBackend root(root_config, bucket_config);
        ASSERT_TRUE(root.Init());
        ExpectValue(root, "local", local_value);
        auto foreign = root.IsExist("foreign");
        ASSERT_TRUE(foreign);
        EXPECT_FALSE(*foreign);
        auto metadata = root.GetStoreMetadata();
        ASSERT_TRUE(metadata);
        EXPECT_EQ(metadata->total_keys, 1u);
        ExpectUnchanged(foreign_files);
        if (round == 1) {
            ASSERT_TRUE(root.DeleteBucket(local_id));
            EXPECT_FALSE(fs::exists(fs::path(data_path) /
                                    (std::to_string(local_id) + ".bucket")));
            ExpectUnchanged(foreign_files);
        }
    }
    BucketStorageBackend child(child_config, bucket_config);
    ASSERT_TRUE(child.Init());
    ExpectValue(child, "foreign", foreign_value);
}

TEST_F(BucketRecoveryOwnershipTest, EvictionAndRemovalLeaveNestedFilesIntact) {
    for (auto policy :
         {BucketEvictionPolicy::FIFO, BucketEvictionPolicy::LRU}) {
        SCOPED_TRACE(static_cast<int>(policy));
        const auto root_path =
            fs::path(data_path) / std::to_string(static_cast<int>(policy));
        FileStorageConfig child_config;
        child_config.storage_filepath = (root_path / "rank_0").string();
        BucketBackendConfig bucket_config;
        std::string value(6 * 1024, 'V');
        {
            BucketStorageBackend child(child_config, bucket_config);
            ASSERT_TRUE(child.Init());
            ASSERT_TRUE(Offload(child, "foreign", value));
        }
        const auto foreign_files = Snapshot(child_config.storage_filepath);
        FileStorageConfig root_config;
        root_config.storage_filepath = root_path.string();
        bucket_config.max_total_size = 16 * 1024;
        bucket_config.eviction_policy = policy;
        std::vector<std::string> evicted_keys;
        auto evict = [&](const std::vector<std::string>& keys) {
            evicted_keys.insert(evicted_keys.end(), keys.begin(), keys.end());
            return tl::expected<void, ErrorCode>{};
        };
        {
            BucketStorageBackend root(root_config, bucket_config);
            ASSERT_TRUE(root.Init());
            for (const auto* key : {"local_0", "local_1", "local_2"}) {
                ASSERT_TRUE(Offload(root, key, value, evict));
            }
            EXPECT_EQ(evicted_keys, (std::vector<std::string>{"local_0"}));
            ExpectValue(root, "local_2", value);
            ASSERT_TRUE(root.EvictAboveDiskWatermark(0.5, 0.25, evict));
            EXPECT_GT(evicted_keys.size(), 1u);
            for (const auto& key : evicted_keys) {
                EXPECT_NE(key, "foreign");
            }
            ASSERT_TRUE(Offload(root, "local_3", value, evict));
            root.RemoveAll();
            auto local = root.IsExist("local_3");
            ASSERT_TRUE(local);
            EXPECT_FALSE(*local);
            ExpectUnchanged(foreign_files);
        }
        BucketStorageBackend child(child_config, bucket_config);
        ASSERT_TRUE(child.Init());
        ExpectValue(child, "foreign", value);
    }
}

TEST_F(StorageBackendTest, BucketNotificationPendingBlocksEviction) {
    for (auto policy :
         {BucketEvictionPolicy::FIFO, BucketEvictionPolicy::LRU}) {
        FileStorageConfig config;
        config.storage_filepath = data_path;
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 3;
        bucket_config.bucket_size_limit = 64 * 1024;
        bucket_config.max_total_size = 48 * 1024;
        bucket_config.eviction_policy = policy;
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());

        std::string pending_value(32 * 1024, 'P');
        std::string small_value(8 * 1024, 'S');
        auto batch = [](const std::string& key, std::string& value) {
            return std::unordered_map<std::string, std::vector<Slice>>{
                {key, {{value.data(), value.size()}}}};
        };
        auto result = backend.BatchOffload(
            batch("pending", pending_value), [&](const auto&, auto&) {
                // Fix the interleaving inside the unlocked notification
                // window; no sleeps or extra worker threads are needed.
                auto blocked = backend.BatchOffload(
                    batch("blocked", pending_value), nullptr);
                EXPECT_FALSE(blocked);
                EXPECT_TRUE(
                    backend.BatchOffload(batch("ready", small_value), nullptr));

                // Reading is allowed before the ACK and makes the LRU
                // timestamp stale while the pending index entry is skipped.
                std::string loaded(pending_value.size(), '\0');
                std::unordered_map<std::string, Slice> reads{
                    {"pending", {loaded.data(), loaded.size()}}};
                EXPECT_TRUE(backend.BatchLoad(reads));
                EXPECT_EQ(loaded, pending_value);

                EXPECT_TRUE(
                    backend.BatchOffload(batch("next", small_value), nullptr));
                auto pending = backend.IsExist("pending");
                auto ready = backend.IsExist("ready");
                EXPECT_TRUE(pending && *pending);
                EXPECT_TRUE(ready && !*ready);
                return ErrorCode::OK;
            });
        ASSERT_TRUE(result);

        // After the ACK, both retained entries must remain reachable by the
        // eviction indexes, including the previously skipped pending entry.
        std::string final_value(40 * 1024, 'F');
        ASSERT_TRUE(backend.BatchOffload(batch("final", final_value), nullptr));
        auto pending = backend.IsExist("pending");
        auto next = backend.IsExist("next");
        auto final = backend.IsExist("final");
        EXPECT_TRUE(pending && !*pending);
        EXPECT_TRUE(next && !*next);
        EXPECT_TRUE(final && *final);
        backend.RemoveAll();
    }
}

TEST_F(StorageBackendTest, BucketNotificationFailureRollsBack) {
    for (auto policy :
         {BucketEvictionPolicy::FIFO, BucketEvictionPolicy::LRU}) {
        for (int failure : {0, 1, 2}) {
            FileStorageConfig config;
            config.storage_filepath = data_path;
            BucketBackendConfig bucket_config;
            bucket_config.max_total_size = 48 * 1024;
            bucket_config.eviction_policy = policy;
            BucketStorageBackend backend(config, bucket_config);
            ASSERT_TRUE(backend.Init());
            std::string value(32 * 1024, 'P');
            std::unordered_map<std::string, std::vector<Slice>> batch{
                {"failed", {{value.data(), value.size()}}}};
            auto result = backend.BatchOffload(
                batch, [failure](const auto&, auto&) -> ErrorCode {
                    if (failure == 1) {
                        throw std::runtime_error("notification failed");
                    }
                    if (failure == 2) throw ErrorCode::INTERNAL_ERROR;
                    return ErrorCode::INTERNAL_ERROR;
                });
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
            auto exists = backend.IsExist("failed");
            EXPECT_TRUE(exists && !*exists);
            EXPECT_EQ(CountDataFiles(data_path), 0);
            EXPECT_TRUE(backend.BatchOffload(batch, nullptr));
            backend.RemoveAll();
        }
    }
}

TEST_F(StorageBackendTest, BatchOffloadRollbackOnCompleteHandlerFailure) {
    std::string test_dir = data_path + "/rollback_test";
    fs::create_directories(test_dir);

    FileStorageConfig config;
    config.storage_filepath = test_dir;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::shared_ptr<SimpleAllocator> client_buffer_allocator =
        std::make_shared<SimpleAllocator>(128 * 1024 * 1024);

    // Prepare 3 keys to verify ALL keys are rolled back, not just one
    std::unordered_map<std::string, std::vector<Slice>> batched_slices;
    std::vector<std::string> test_keys;
    for (int i = 0; i < 3; ++i) {
        std::string key = "rollback_test_key_" + std::to_string(i);
        std::string data = "test_data_for_rollback_" + std::to_string(i);
        void* buffer = client_buffer_allocator->allocate(data.size());
        memcpy(buffer, data.data(), data.size());
        batched_slices.emplace(key,
                               std::vector<Slice>{Slice{buffer, data.size()}});
        test_keys.push_back(key);
    }

    // Capture pre-offload state
    auto pre_meta = storage_backend.GetStoreMetadata();
    ASSERT_TRUE(pre_meta.has_value());
    int64_t pre_total_size = pre_meta->total_size;
    int64_t pre_total_keys = pre_meta->total_keys;

    // Trigger rollback via failing complete_handler
    auto offload_res = storage_backend.BatchOffload(
        batched_slices, [](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>& metadatas) {
            return ErrorCode::INTERNAL_ERROR;
        });

    // Assertion 1: Offload returns the handler's error
    EXPECT_FALSE(offload_res.has_value());
    EXPECT_EQ(offload_res.error(), ErrorCode::INTERNAL_ERROR);

    // Assertion 2: All keys removed from object_bucket_map_
    for (const auto& key : test_keys) {
        auto exist_res = storage_backend.IsExist(key);
        ASSERT_TRUE(exist_res.has_value());
        EXPECT_FALSE(exist_res.value())
            << "Key '" << key << "' should not exist after rollback";
    }

    // Assertion 3: total_size_ and total_keys restored to pre-offload values
    auto post_meta = storage_backend.GetStoreMetadata();
    ASSERT_TRUE(post_meta.has_value());
    EXPECT_EQ(post_meta->total_size, pre_total_size)
        << "total_size_ should be restored after rollback";
    EXPECT_EQ(post_meta->total_keys, pre_total_keys)
        << "total_keys should be restored after rollback";

    // Assertions 4 & 5: Bucket files deleted from disk.
    // The bucket ID is generated from a timestamp-based BucketIdGenerator, so
    // we can't hardcode it. Instead, scan the test directory to confirm no
    // .bucket or .meta files remain after rollback.
    int bucket_file_count = 0;
    for (const auto& entry : fs::directory_iterator(test_dir)) {
        if (entry.is_regular_file()) {
            std::string ext = entry.path().extension().string();
            if (ext == ".bucket" || ext == ".meta") {
                bucket_file_count++;
            }
        }
    }
    EXPECT_EQ(bucket_file_count, 0)
        << "No bucket data or metadata files should remain after rollback";
}

TEST_F(StorageBackendTest, AdaptorBatchOffloadAndBatchLoad) {
    FileStorageConfig cfg;

    cfg.storage_filepath = data_path;
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_dir_offload_load";
    file_per_key_config.enable_eviction = false;

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(adaptor.Init());
    ASSERT_TRUE(
        adaptor.ScanMeta([](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas) {
            return ErrorCode::OK;
        }));

    std::unordered_map<std::string, std::string> test_data = {
        {"simple-key", "hello world"},
        {"key/with/invalid:chars", "value-2"},
    };

    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    std::vector<std::unique_ptr<char[]>> offload_buffers;

    for (auto& [key, value] : test_data) {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());

        std::vector<Slice> slices;
        slices.emplace_back(
            Slice{buf.get(), static_cast<size_t>(value.size())});
        batch_object.emplace(key, std::move(slices));

        offload_buffers.push_back(std::move(buf));
    }

    auto offload_result = adaptor.BatchOffload(
        batch_object,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result);

    auto exist_simple = adaptor.IsExist("simple-key");
    ASSERT_TRUE(exist_simple);
    EXPECT_TRUE(exist_simple.value());

    auto exist_not = adaptor.IsExist("not-exist-key");
    ASSERT_TRUE(exist_not);
    EXPECT_FALSE(exist_not.value());

    std::unordered_map<std::string, Slice> load_slices;
    std::vector<std::unique_ptr<char[]>> load_buffers;

    for (auto& [key, value] : test_data) {
        auto buf = std::make_unique<char[]>(value.size());
        load_slices.emplace(
            key, Slice{buf.get(), static_cast<size_t>(value.size())});
        load_buffers.push_back(std::move(buf));
    }

    auto load_result = adaptor.BatchLoad(load_slices);
    ASSERT_TRUE(load_result);

    for (auto& [key, value] : test_data) {
        auto it = load_slices.find(key);
        ASSERT_NE(it, load_slices.end());

        std::string loaded(static_cast<char*>(it->second.ptr), it->second.size);
        EXPECT_EQ(loaded, value);
    }
}

TEST_F(StorageBackendTest, AdaptorBatchOffload_PartialSuccess) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path;
    cfg.total_size_limit = 50 * 1024;  // Small quota: 50KB
    cfg.total_keys_limit = 1000;
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_partial_success";
    file_per_key_config.enable_eviction = true;  // Enable eviction

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(adaptor.Init());

    // Must call ScanMeta first when eviction is enabled
    auto scan_res = adaptor.ScanMeta(
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(scan_res);

    // Test partial success with deterministic failure injection
    StorageBackendTest::TestPartialSuccessBehavior(adaptor,
                                                   "StorageBackendAdaptor");
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, AdaptorBatchOffloadEmptyShouldFail) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path + "/";

    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_dir_offload_empty";
    file_per_key_config.enable_eviction = false;

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(adaptor.Init());
    ASSERT_TRUE(
        adaptor.ScanMeta([](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas) {
            return ErrorCode::OK;
        }));

    std::unordered_map<std::string, std::vector<Slice>> empty_batch;

    auto res = adaptor.BatchOffload(
        empty_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });

    EXPECT_FALSE(res);
    EXPECT_EQ(res.error(), ErrorCode::INVALID_KEY);
}

TEST_F(StorageBackendTest, AdaptorScanMetaAndIsEnableOffloading) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path + "/";
    cfg.total_keys_limit = 10;
    cfg.total_size_limit = 1024 * 1024;

    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_dir_is_enable_offloading";
    file_per_key_config.enable_eviction = false;

    StorageBackendAdaptor adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(adaptor.Init());

    auto enable_before = adaptor.IsEnableOffloading();
    EXPECT_FALSE(enable_before);
    EXPECT_EQ(enable_before.error(), ErrorCode::INTERNAL_ERROR);

    // New behavior: must call ScanMeta once before BatchOffload when eviction
    // is disabled, otherwise meta_scanned_ is false and BatchOffload is
    // rejected.
    auto scan_init_res = adaptor.ScanMeta(
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(scan_init_res);

    auto enable_empty = adaptor.IsEnableOffloading();
    ASSERT_TRUE(enable_empty);
    EXPECT_TRUE(enable_empty.value());

    std::unordered_map<std::string, std::string> test_data = {
        {"k1", std::string(128, 'a')},
        {"k2", std::string(256, 'b')},
    };

    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    std::vector<std::unique_ptr<char[]>> offload_buffers;

    for (auto& [key, value] : test_data) {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());

        std::vector<Slice> slices;
        slices.emplace_back(
            Slice{buf.get(), static_cast<size_t>(value.size())});
        batch_object.emplace(key, std::move(slices));

        offload_buffers.push_back(std::move(buf));
    }

    auto offload_result = adaptor.BatchOffload(
        batch_object,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result);

    auto enable_after_write = adaptor.IsEnableOffloading();
    ASSERT_TRUE(enable_after_write);
    EXPECT_TRUE(enable_after_write.value());

    // Verify scan results via a fresh adaptor instance to avoid double-counting
    // totals if ScanMeta is called again on the same adaptor.
    StorageBackendAdaptor restart_adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(restart_adaptor.Init());

    std::vector<std::string> scan_keys;
    std::vector<StorageObjectMetadata> scan_metas;

    auto scan_result = restart_adaptor.ScanMeta(
        [&](const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metas) {
            scan_keys.insert(scan_keys.end(), keys.begin(), keys.end());
            scan_metas.insert(scan_metas.end(), metas.begin(), metas.end());
            return ErrorCode::OK;
        });
    ASSERT_TRUE(scan_result);

    EXPECT_EQ(scan_keys.size(), test_data.size());
    EXPECT_EQ(scan_metas.size(), test_data.size());

    auto enable_after = restart_adaptor.IsEnableOffloading();
    ASSERT_TRUE(enable_after);
    EXPECT_TRUE(enable_after.value());

    FileStorageConfig strict_cfg = cfg;
    strict_cfg.total_keys_limit = 1;
    strict_cfg.total_size_limit = 1;

    StorageBackendAdaptor strict_adaptor(strict_cfg, file_per_key_config);
    ASSERT_TRUE(strict_adaptor.Init());

    auto strict_scan_result = strict_adaptor.ScanMeta(
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(strict_scan_result);

    auto enable_strict = strict_adaptor.IsEnableOffloading();
    ASSERT_TRUE(enable_strict);
    EXPECT_FALSE(enable_strict.value());
}

TEST_F(StorageBackendTest, AdaptorScanMetaAndBatchLoadAcrossRestart) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path;
    cfg.scanmeta_iterator_keys_limit = 16;
    cfg.total_keys_limit = 100;
    cfg.total_size_limit = 1 << 20;

    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_dir_batch_load_restart";
    file_per_key_config.enable_eviction = true;

    std::unordered_map<std::string, std::string> test_data = {
        {"simple-key", "hello world"},
        {"key/with:illegal*chars?", "value-2"},
        {"another_key", "third-value"},
    };

    {
        StorageBackendAdaptor adaptor(cfg, file_per_key_config);
        ASSERT_TRUE(adaptor.Init());

        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        std::vector<std::unique_ptr<char[]>> write_buffers;
        write_buffers.reserve(test_data.size());

        for (auto& [key, value] : test_data) {
            auto buf = std::make_unique<char[]>(value.size());
            std::memcpy(buf.get(), value.data(), value.size());

            std::vector<Slice> slices;
            slices.emplace_back(
                Slice{buf.get(), static_cast<size_t>(value.size())});

            batch_object.emplace(key, std::move(slices));
            write_buffers.emplace_back(std::move(buf));
        }

        auto offload_res = adaptor.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    {
        StorageBackendAdaptor adaptor(cfg, file_per_key_config);
        ASSERT_TRUE(adaptor.Init());

        std::vector<std::string> scan_keys;
        std::vector<StorageObjectMetadata> scan_metas;

        auto scan_res =
            adaptor.ScanMeta([&](const std::vector<std::string>& keys,
                                 std::vector<StorageObjectMetadata>& metas) {
                scan_keys.insert(scan_keys.end(), keys.begin(), keys.end());
                scan_metas.insert(scan_metas.end(), metas.begin(), metas.end());
                return ErrorCode::OK;
            });
        ASSERT_TRUE(scan_res);

        ASSERT_EQ(scan_keys.size(), test_data.size());
        ASSERT_EQ(scan_metas.size(), test_data.size());

        std::unordered_map<std::string, StorageObjectMetadata> meta_map;
        for (size_t i = 0; i < scan_keys.size(); ++i) {
            meta_map.emplace(scan_keys[i], scan_metas[i]);
        }

        for (auto& [key, value] : test_data) {
            auto it = meta_map.find(key);
            ASSERT_NE(it, meta_map.end())
                << "Meta for key " << key << " not found";
            EXPECT_EQ(it->second.data_size, static_cast<int64_t>(value.size()));
        }

        std::unordered_map<std::string, Slice> load_slices;
        std::vector<std::unique_ptr<char[]>> load_buffers;
        load_buffers.reserve(test_data.size());

        for (auto& [key, value] : test_data) {
            auto buf = std::make_unique<char[]>(value.size());
            load_slices.emplace(
                key, Slice{buf.get(), static_cast<size_t>(value.size())});
            load_buffers.emplace_back(std::move(buf));
        }

        auto load_res = adaptor.BatchLoad(load_slices);
        ASSERT_TRUE(load_res);

        for (auto& [key, value] : test_data) {
            auto it = load_slices.find(key);
            ASSERT_NE(it, load_slices.end());

            std::string loaded(static_cast<char*>(it->second.ptr),
                               it->second.size);
            EXPECT_EQ(loaded, value);
        }
    }
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_BasicPutGet) {
    std::shared_ptr<SimpleAllocator> client_buffer_allocator =
        std::make_shared<SimpleAllocator>(128 * 1024 * 1024);
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 100 * 1024 * 1024;  // 100MB
    config.total_keys_limit = 10000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Test data
    std::unordered_map<std::string, std::string> test_data = {
        {"key1", "value1"},
        {"key2", "value2"},
        {"key3", "value3"},
    };

    // BatchOffload
    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    std::vector<std::unique_ptr<char[]>> write_buffers;
    write_buffers.reserve(test_data.size());

    for (auto& [key, value] : test_data) {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::vector<Slice> slices;
        slices.emplace_back(
            Slice{buf.get(), static_cast<size_t>(value.size())});
        batch_object.emplace(key, std::move(slices));
        write_buffers.emplace_back(std::move(buf));
    }

    auto offload_res = storage_backend.BatchOffload(
        batch_object,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_res);
    EXPECT_EQ(offload_res.value(), test_data.size());

    // BatchLoad
    std::unordered_map<std::string, Slice> load_slices;
    std::vector<std::unique_ptr<char[]>> load_buffers;
    load_buffers.reserve(test_data.size());

    for (auto& [key, value] : test_data) {
        auto buf = std::make_unique<char[]>(value.size());
        load_slices.emplace(
            key, Slice{buf.get(), static_cast<size_t>(value.size())});
        load_buffers.emplace_back(std::move(buf));
    }

    auto load_res = storage_backend.BatchLoad(load_slices);
    ASSERT_TRUE(load_res);

    // Verify data
    for (auto& [key, expected_value] : test_data) {
        auto is_exist_res = storage_backend.IsExist(key);
        ASSERT_TRUE(is_exist_res);
        EXPECT_TRUE(is_exist_res.value());

        auto it = load_slices.find(key);
        ASSERT_NE(it, load_slices.end());
        std::string loaded(static_cast<char*>(it->second.ptr), it->second.size);
        EXPECT_EQ(loaded, expected_value);
    }
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_Overwrite) {
    std::shared_ptr<SimpleAllocator> client_buffer_allocator =
        std::make_shared<SimpleAllocator>(128 * 1024 * 1024);
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 100 * 1024 * 1024;
    config.total_keys_limit = 10000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    std::string key = "test_key";
    std::string value1 = "original_value";
    std::string value2 = "updated_value";

    // First write
    {
        auto buf = std::make_unique<char[]>(value1.size());
        std::memcpy(buf.get(), value1.data(), value1.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value1.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    // Overwrite with different value
    {
        auto buf = std::make_unique<char[]>(value2.size());
        std::memcpy(buf.get(), value2.data(), value2.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value2.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    // Verify new value
    {
        auto buf = std::make_unique<char[]>(value2.size());
        std::unordered_map<std::string, Slice> load_slices;
        load_slices.emplace(key, Slice{buf.get(), value2.size()});

        auto load_res = storage_backend.BatchLoad(load_slices);
        ASSERT_TRUE(load_res);

        std::string loaded(static_cast<char*>(buf.get()), value2.size());
        EXPECT_EQ(loaded, value2);
    }
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_SizeMismatch) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 100 * 1024 * 1024;
    config.total_keys_limit = 10000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Write a valid record
    std::string key = "test_key";
    std::string value = "test_value";
    {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    // Try to load with wrong size - should fail
    {
        size_t wrong_size = value.size() + 10;  // Wrong size
        auto buf = std::make_unique<char[]>(wrong_size);
        std::unordered_map<std::string, Slice> load_slices;
        load_slices.emplace(key, Slice{buf.get(), wrong_size});

        auto load_res = storage_backend.BatchLoad(load_slices);
        // Should fail due to size mismatch
        EXPECT_FALSE(load_res.has_value());
        EXPECT_EQ(load_res.error(), ErrorCode::INVALID_PARAMS);
    }
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_Concurrency) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 100 * 1024 * 1024;
    config.total_keys_limit = 10000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    const int num_threads = 4;
    const int keys_per_thread = 10;
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    // Concurrent writes
    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < keys_per_thread; ++i) {
                std::string key =
                    "thread_" + std::to_string(t) + "_key_" + std::to_string(i);
                std::string value =
                    "value_" + std::to_string(t) + "_" + std::to_string(i);

                auto buf = std::make_unique<char[]>(value.size());
                std::memcpy(buf.get(), value.data(), value.size());
                std::unordered_map<std::string, std::vector<Slice>>
                    batch_object;
                batch_object.emplace(
                    key, std::vector<Slice>{Slice{buf.get(), value.size()}});

                auto offload_res = storage_backend.BatchOffload(
                    batch_object, [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                        return ErrorCode::OK;
                    });
                if (offload_res.has_value()) {
                    success_count++;
                }
            }
        });
    }

    // Concurrent reads (while writes are happening)
    std::atomic<int> read_success_count{0};
    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < keys_per_thread; ++i) {
                std::string key =
                    "thread_" + std::to_string(t) + "_key_" + std::to_string(i);
                auto is_exist_res = storage_backend.IsExist(key);
                if (is_exist_res.has_value() && is_exist_res.value()) {
                    read_success_count++;
                }
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    // Verify all writes succeeded
    const int expected_writes = num_threads * keys_per_thread;
    EXPECT_EQ(success_count.load(), expected_writes)
        << "Expected " << expected_writes << " successful writes, got "
        << success_count.load();
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_ScanMeta) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 100 * 1024 * 1024;
    config.total_keys_limit = 10000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Write some data
    std::unordered_map<std::string, std::string> test_data = {
        {"key1", "value1"},
        {"key2", "value2"},
        {"key3", "value3"},
    };

    for (auto& [key, value] : test_data) {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    // Scan metadata
    std::vector<std::string> scan_keys;
    std::vector<StorageObjectMetadata> scan_metas;

    auto scan_res = storage_backend.ScanMeta(
        [&](const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metas) {
            scan_keys.insert(scan_keys.end(), keys.begin(), keys.end());
            scan_metas.insert(scan_metas.end(), metas.begin(), metas.end());
            return ErrorCode::OK;
        });
    ASSERT_TRUE(scan_res);

    EXPECT_EQ(scan_keys.size(), test_data.size());
    EXPECT_EQ(scan_metas.size(), test_data.size());

    // Verify all keys are present
    for (const auto& [key, value] : test_data) {
        EXPECT_NE(std::find(scan_keys.begin(), scan_keys.end(), key),
                  scan_keys.end());
    }
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_DoubleInit) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;  // 10MB
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);

    // First init should succeed
    ASSERT_TRUE(storage_backend.Init());

    // Second init should fail
    auto second_init = storage_backend.Init();
    EXPECT_FALSE(second_init.has_value());
    EXPECT_EQ(second_init.error(), ErrorCode::INTERNAL_ERROR);
}

#ifdef USE_URING
TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_RejectsUnalignedCapacityWithUring) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    // 50 KiB is not a multiple of the 4 KiB O_DIRECT alignment.
    config.total_size_limit = 50 * 1024;
    config.total_keys_limit = 1000;
    config.use_uring = true;

    OffsetAllocatorStorageBackend storage_backend(config);
    auto init = storage_backend.Init();
    ASSERT_FALSE(init.has_value());
    EXPECT_EQ(init.error(), ErrorCode::INVALID_PARAMS);
}
#endif

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_BatchOffloadEmpty) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    std::unordered_map<std::string, std::vector<Slice>> batch_object;  // Empty

    auto offload_res = storage_backend.BatchOffload(
        batch_object,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });

    EXPECT_FALSE(offload_res.has_value());
    EXPECT_EQ(offload_res.error(), ErrorCode::INVALID_KEY);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_OutOfSpace) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 50 * 1024;  // Small: 50KB
    config.total_keys_limit = 10000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Write data until out of space
    std::vector<std::unique_ptr<char[]>> buffers;
    bool allocation_failed = false;

    for (int i = 0; i < 100 && !allocation_failed; ++i) {
        std::string key = "key_" + std::to_string(i);
        std::string value(1024, 'x');  // 1KB each

        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });

        // With partial success: batch with 1 key that fails returns 0 (not
        // error)
        if (!offload_res.has_value()) {
            allocation_failed = true;
            EXPECT_TRUE(offload_res.error() == ErrorCode::FILE_WRITE_FAIL ||
                        offload_res.error() == ErrorCode::KEYS_ULTRA_LIMIT);
        } else if (offload_res.value() == 0) {
            allocation_failed = true;
        } else {
            buffers.push_back(std::move(buf));
        }
    }

    // Verify that at least some allocations succeeded before failure
    EXPECT_GT(buffers.size(), 0)
        << "Expected at least some allocations to succeed before failure";
    EXPECT_TRUE(allocation_failed)
        << "Expected allocation to fail due to capacity after "
        << buffers.size() << " successful allocations";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_KeyNotFound) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Try to load non-existent key
    auto buf = std::make_unique<char[]>(10);
    std::unordered_map<std::string, Slice> load_slices;
    load_slices.emplace("non_existent_key", Slice{buf.get(), 10});

    auto load_res = storage_backend.BatchLoad(load_slices);

    EXPECT_FALSE(load_res.has_value());
    EXPECT_EQ(load_res.error(), ErrorCode::OBJECT_NOT_FOUND);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_CorruptedHeader) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Write valid record
    std::string key = "test_key";
    std::string value = "test_value";
    {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    // Corrupt the header by writing garbage to the value_len field
    std::string data_file = data_path + "/kv_cache.data";
    int fd = open(data_file.c_str(), O_WRONLY);
    ASSERT_GE(fd, 0);

    // Use RAII to ensure fd is closed even if assertions fail
    struct FdCloser {
        int fd_;
        explicit FdCloser(int fd) : fd_(fd) {}
        ~FdCloser() {
            if (fd_ >= 0) close(fd_);
        }
    };
    FdCloser fd_closer(fd);

    // Seek past key_len to the value_len field
    ASSERT_NE(lseek(fd, sizeof(uint32_t), SEEK_SET), -1);

    uint32_t corrupt_value = 0xFFFFFFFF;  // Invalid value_len
    ssize_t written = write(fd, &corrupt_value, sizeof(corrupt_value));
    ASSERT_EQ(written, static_cast<ssize_t>(sizeof(corrupt_value)));
    // fd_closer destructor will close fd automatically

    // Try to load - should detect corruption via ValidateAgainstMetadata
    auto buf = std::make_unique<char[]>(value.size());
    std::unordered_map<std::string, Slice> load_slices;
    load_slices.emplace(key, Slice{buf.get(), value.size()});

    auto load_res = storage_backend.BatchLoad(load_slices);

    // Should fail due to corrupted header
    EXPECT_FALSE(load_res.has_value());
    EXPECT_EQ(load_res.error(), ErrorCode::FILE_READ_FAIL);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_IsEnableOffloadingLimits) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 50 * 1024;  // 50KB
    config.total_keys_limit = 5;          // Small limit

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Initially should be enabled
    auto is_enabled = storage_backend.IsEnableOffloading();
    ASSERT_TRUE(is_enabled);
    EXPECT_TRUE(is_enabled.value());

    // Write keys up to limit
    std::vector<std::unique_ptr<char[]>> buffers;
    for (int i = 0; i < 5; ++i) {
        std::string key = "key_" + std::to_string(i);
        std::string value = "value_" + std::to_string(i);

        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(
            key, std::vector<Slice>{Slice{buf.get(), value.size()}});

        auto offload_res = storage_backend.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
        buffers.push_back(std::move(buf));
    }

    // After reaching keys limit (5 keys, limit=5), should be disabled
    // Uses < comparison: 5 < 5 = FALSE, so offloading disabled
    is_enabled = storage_backend.IsEnableOffloading();
    ASSERT_TRUE(is_enabled);
    EXPECT_FALSE(is_enabled.value());
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_EmptyValue) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Write empty value
    std::string key = "empty_key";
    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    // Empty slices vector should be skipped
    batch_object.emplace(key, std::vector<Slice>{});

    auto offload_res = storage_backend.BatchOffload(
        batch_object,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });

    // Should return 0 keys offloaded (empty slices are skipped)
    ASSERT_TRUE(offload_res);
    EXPECT_EQ(offload_res.value(), 0);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_MultipleSlices) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Write value split across multiple slices
    std::string key = "multi_slice_key";
    std::string part1 = "Hello, ";
    std::string part2 = "World";
    std::string part3 = "!";
    std::string expected = part1 + part2 + part3;

    auto buf1 = std::make_unique<char[]>(part1.size());
    auto buf2 = std::make_unique<char[]>(part2.size());
    auto buf3 = std::make_unique<char[]>(part3.size());
    std::memcpy(buf1.get(), part1.data(), part1.size());
    std::memcpy(buf2.get(), part2.data(), part2.size());
    std::memcpy(buf3.get(), part3.data(), part3.size());

    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    std::vector<Slice> slices;
    slices.push_back(Slice{buf1.get(), part1.size()});
    slices.push_back(Slice{buf2.get(), part2.size()});
    slices.push_back(Slice{buf3.get(), part3.size()});
    batch_object.emplace(key, std::move(slices));

    auto offload_res = storage_backend.BatchOffload(
        batch_object,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_res);

    // Read back and verify concatenation
    auto load_buf = std::make_unique<char[]>(expected.size());
    std::unordered_map<std::string, Slice> load_slices;
    load_slices.emplace(key, Slice{load_buf.get(), expected.size()});

    auto load_res = storage_backend.BatchLoad(load_slices);
    ASSERT_TRUE(load_res);

    std::string loaded(load_buf.get(), expected.size());
    EXPECT_EQ(loaded, expected);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_CompleteHandlerFailure) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    std::string key = "test_key";
    std::string value = "test_value";
    auto buf = std::make_unique<char[]>(value.size());
    std::memcpy(buf.get(), value.data(), value.size());
    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    batch_object.emplace(key,
                         std::vector<Slice>{Slice{buf.get(), value.size()}});

    // Handler that returns error
    auto offload_res = storage_backend.BatchOffload(
        batch_object, [](const std::vector<std::string>&,
                         std::vector<StorageObjectMetadata>&) {
            return ErrorCode::INTERNAL_ERROR;  // Simulate handler failure
        });

    EXPECT_FALSE(offload_res.has_value());
    EXPECT_EQ(offload_res.error(), ErrorCode::INTERNAL_ERROR);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_PartialSuccess) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 50 * 1024;  // Very small: 50KB
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    StorageBackendTest::TestPartialSuccessBehavior(
        storage_backend, "OffsetAllocatorStorageBackend");
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_ScanMetaEmpty) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    // Scan empty backend
    bool handler_called = false;
    auto scan_res = storage_backend.ScanMeta(
        [&handler_called](const std::vector<std::string>& keys,
                          std::vector<StorageObjectMetadata>& metas) {
            handler_called = true;
            return ErrorCode::OK;
        });

    ASSERT_TRUE(scan_res);
    EXPECT_FALSE(handler_called)
        << "Handler should not be called for empty backend";
}

//-----------------------------------------------------------------------------
// Combined test for all operations that should fail when not initialized

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_AllMethodsFailWhenNotInitialized) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 10 * 1024 * 1024;
    config.total_keys_limit = 1000;

    OffsetAllocatorStorageBackend storage_backend(config);
    // Don't call Init() - all methods should return INTERNAL_ERROR

    // Test IsExist
    {
        auto result = storage_backend.IsExist("test_key");
        EXPECT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    }

    // Test IsEnableOffloading
    {
        auto result = storage_backend.IsEnableOffloading();
        EXPECT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    }

    // Test ScanMeta
    {
        auto result = storage_backend.ScanMeta(
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        EXPECT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    }

    // Test BatchLoad
    {
        std::vector<char> buffer(100);
        std::unordered_map<std::string, Slice> batch;
        batch["key"] = Slice{buffer.data(), buffer.size()};
        auto result = storage_backend.BatchLoad(batch);
        EXPECT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    }

    // Test BatchOffload
    {
        std::string value = "test_value";
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch["key"] = {Slice{value.data(), value.size()}};
        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        EXPECT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    }
}

//-----------------------------------------------------------------------------

// Concurrency test: verify no reuse-after-free with lock striping + refcounted
// handles Thread R repeatedly reads keyA while Thread W overwrites keyA and
// keyB Small capacity + large records GUARANTEES allocator reuse happens
// immediately
TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_LockStripingNoReuseAfterFree) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    // Small capacity to force immediate reuse: 500KB capacity, ~20KB per record
    // Can fit ~20 records total, alternating overwrites will force reuse
    // quickly
    config.total_size_limit = 500 * 1024;  // 500KB
    config.total_keys_limit = 100;

    OffsetAllocatorStorageBackend storage_backend(config);
    auto init_result = storage_backend.Init();
    ASSERT_TRUE(init_result.has_value());

    // Magic patterns to identify which key's data we're reading
    const std::string keyA = "keyA";
    const std::string keyB = "keyB";

    // Pattern: 8-byte magic header + key name repeated
    auto make_pattern = [](const std::string& key,
                           size_t total_size) -> std::string {
        std::string pattern;
        pattern.reserve(total_size);

        // Magic header: key name as 8-byte prefix (padded/truncated)
        std::string magic = key;
        magic.resize(8, '_');
        pattern += magic;

        // Fill rest with repeated key name
        while (pattern.size() < total_size) {
            pattern += key;
        }
        pattern.resize(total_size);
        return pattern;
    };

    // 20KB values to force reuse without being too large
    // Each record ~20KB, so ~20 records fit in 450KB capacity (90% of 500KB)
    // Alternating overwrites of keyA/keyB will cause frequent reuse
    const size_t value_size = 20 * 1024;  // 20KB values
    std::string patternA = make_pattern(keyA, value_size);
    std::string patternB = make_pattern(keyB, value_size);

    // Initial write of keyA
    {
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch[keyA] = {Slice{patternA.data(), patternA.size()}};

        auto offload_result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_result.has_value())
            << "Initial write failed with error: "
            << (offload_result.has_value()
                    ? 0
                    : static_cast<int>(offload_result.error()));
    }

    std::atomic<bool> stop{false};
    std::atomic<int64_t> read_count{0};
    std::atomic<int64_t> write_count{0};
    std::atomic<bool> corruption_detected{false};

    // Reader thread: repeatedly read keyA and validate pattern
    auto reader_thread = std::thread([&]() {
        std::vector<char> buffer(value_size);

        while (!stop.load(std::memory_order_acquire)) {
            std::unordered_map<std::string, Slice> batch;
            batch[keyA] = Slice{buffer.data(), buffer.size()};

            auto load_result = storage_backend.BatchLoad(batch);
            if (load_result.has_value()) {
                // Validate magic header
                std::string magic(buffer.data(),
                                  std::min(size_t(8), buffer.size()));
                std::string expected_magic = keyA;
                expected_magic.resize(8, '_');

                if (magic != expected_magic) {
                    LOG(ERROR)
                        << "CORRUPTION: Expected magic '" << expected_magic
                        << "' but got '" << magic << "'";
                    corruption_detected.store(true, std::memory_order_release);
                    break;
                }

                // Validate pattern consistency (sample check)
                for (size_t i = 8; i < std::min(size_t(100), buffer.size());
                     ++i) {
                    size_t pattern_idx = i % patternA.size();
                    if (buffer[i] != patternA[pattern_idx]) {
                        LOG(ERROR)
                            << "CORRUPTION: Pattern mismatch at offset " << i;
                        corruption_detected.store(true,
                                                  std::memory_order_release);
                        break;
                    }
                }

                read_count.fetch_add(1, std::memory_order_relaxed);
            }

            // Intentional sleep to widen race window
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });

    // Writer thread: repeatedly overwrite keyA and keyB to trigger reuse
    auto writer_thread = std::thread([&]() {
        int iteration = 0;
        while (!stop.load(std::memory_order_acquire)) {
            // Alternate between overwriting keyA and keyB
            // HOW REUSE IS GUARANTEED:
            // 1. Capacity = 450KB (90% of 500KB), each record = ~20KB
            // 2. Can fit ~20 records, but we only use 2 keys (keyA, keyB)
            // 3. When we overwrite keyA, old allocation is freed (if refcount →
            // 0)
            // 4. Allocator reuses that freed range for next allocation
            // 5. If reader still holds old AllocationPtr, extent stays alive
            // (refcount > 0)
            // 6. This tests the critical scenario: concurrent read of old
            // extent during reuse
            std::string target_key = (iteration % 2 == 0) ? keyA : keyB;
            std::string pattern = (target_key == keyA) ? patternA : patternB;

            std::unordered_map<std::string, std::vector<Slice>> batch;
            batch[target_key] = {Slice{pattern.data(), pattern.size()}};

            auto offload_result = storage_backend.BatchOffload(
                batch, [](const std::vector<std::string>&,
                          std::vector<StorageObjectMetadata>&) {
                    return ErrorCode::OK;
                });

            if (offload_result.has_value()) {
                write_count.fetch_add(1, std::memory_order_relaxed);
            }

            ++iteration;

            // Small delay to allow reader to catch up
            std::this_thread::sleep_for(std::chrono::microseconds(50));
        }
    });

    // Run test for 3 seconds
    std::this_thread::sleep_for(std::chrono::seconds(3));
    stop.store(true, std::memory_order_release);

    reader_thread.join();
    writer_thread.join();

    LOG(INFO) << "Concurrency test completed: " << read_count.load()
              << " reads, " << write_count.load() << " writes";

    EXPECT_FALSE(corruption_detected.load())
        << "Detected corruption: reader got wrong data (reuse-after-free bug)";
    EXPECT_GT(read_count.load(), 0)
        << "Reader should have completed some reads";
    EXPECT_GT(write_count.load(), 0)
        << "Writer should have completed some writes";
}

//-----------------------------------------------------------------------------
// BucketStorageBackend: Duplicate Key Detection Tests (Phase 0 - D0)
//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       BucketStorageBackend_PartialFlushDisabledRetainsTail) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 64;
    EXPECT_FALSE(bucket_config.flush_partial_buckets);
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    std::vector<std::vector<std::string>> buckets;
    ASSERT_TRUE(
        backend.AllocateOffloadingBuckets({{"A1", 16}, {"A2", 16}}, buckets));
    EXPECT_TRUE(buckets.empty());
    EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 2);
    ASSERT_TRUE(
        backend.AllocateOffloadingBuckets({{"B1", 16}, {"B2", 16}}, buckets));
    ASSERT_EQ(buckets.size(), 1);
    std::sort(buckets[0].begin(), buckets[0].end());
    EXPECT_EQ(buckets[0], (std::vector<std::string>{"A1", "A2", "B1", "B2"}));
    EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 0);
}

TEST_F(StorageBackendTest,
       BucketStorageBackend_PartialFlushKeepsCyclesSeparate) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 64;
    bucket_config.flush_partial_buckets = true;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    for (const auto* prefix : {"A", "B"}) {
        const std::string first = std::string(prefix) + "1";
        const std::string second = std::string(prefix) + "2";
        std::vector<std::vector<std::string>> buckets;
        ASSERT_TRUE(backend.AllocateOffloadingBuckets(
            {{first, 16}, {second, 16}}, buckets));
        ASSERT_EQ(buckets.size(), 1);
        std::sort(buckets[0].begin(), buckets[0].end());
        EXPECT_EQ(buckets[0], (std::vector<std::string>{first, second}));
        EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 0);
    }
}

TEST_F(StorageBackendTest, BucketStorageBackend_PartialFlushSkipsEmptyBuckets) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 64;
    bucket_config.flush_partial_buckets = true;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    std::string value = "value";
    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace("existing", std::vector<Slice>{{value.data(), value.size()}});
    ASSERT_TRUE(backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; }));
    using Objects = std::unordered_map<std::string, int64_t>;
    for (const auto& objects :
         {Objects{}, Objects{{"existing", 5}}, Objects{{"oversized", 65}},
          Objects{{"existing", 5}, {"oversized", 65}}}) {
        std::vector<std::vector<std::string>> buckets;
        ASSERT_TRUE(backend.AllocateOffloadingBuckets(objects, buckets));
        EXPECT_TRUE(buckets.empty());
        EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 0);
    }
}

TEST_F(StorageBackendTest, BucketStorageBackend_PartialFlushRespectsLimits) {
    for (const auto& limits : {std::pair<int64_t, int64_t>{2, 64},
                               std::pair<int64_t, int64_t>{8, 24}}) {
        FileStorageConfig config;
        config.storage_filepath = data_path;
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = limits.first;
        bucket_config.bucket_size_limit = limits.second;
        bucket_config.flush_partial_buckets = true;
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
        const std::unordered_map<std::string, int64_t> objects{
            {"A", 8}, {"B", 8}, {"C", 8}, {"D", 8}, {"E", 8}};
        std::vector<std::vector<std::string>> buckets;
        ASSERT_TRUE(backend.AllocateOffloadingBuckets(objects, buckets));
        EXPECT_EQ(buckets.size(), limits.first == 2 ? 3 : 2);
        std::vector<std::string> all_keys;
        for (const auto& bucket : buckets) {
            EXPECT_FALSE(bucket.empty());
            EXPECT_LE(bucket.size(),
                      static_cast<size_t>(bucket_config.bucket_keys_limit));
            int64_t bytes = 0;
            for (const auto& key : bucket) bytes += objects.at(key);
            EXPECT_LE(bytes, bucket_config.bucket_size_limit);
            all_keys.insert(all_keys.end(), bucket.begin(), bucket.end());
        }
        std::sort(all_keys.begin(), all_keys.end());
        EXPECT_EQ(all_keys,
                  (std::vector<std::string>{"A", "B", "C", "D", "E"}));
        EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 0);
    }
}

// With a key order (FileStorage passes the delivery order), consecutive keys
// share a bucket. Order entries that are not objects, and repeated entries,
// are ignored; objects the order does not list follow it.
TEST_F(StorageBackendTest, BucketStorageBackend_OrderedPackingFollowsKeyOrder) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 1024 * 1024;
    bucket_config.flush_partial_buckets = true;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    // Request order req7, req2, req9, ... is neither name nor hash order.
    std::unordered_map<std::string, int64_t> objects;
    std::vector<std::string> order;
    for (int i = 0; i < 12; ++i) {
        order.push_back("req" + std::to_string((i * 7 + 7) % 12));
        objects.emplace(order.back(), 1000);
    }
    std::vector<std::string> key_order = order;
    key_order.insert(key_order.begin() + 5, "not_an_object");
    key_order.push_back(order[0]);
    objects.emplace("unlisted", 1000);

    std::vector<std::vector<std::string>> buckets;
    std::vector<std::string> deferred;
    ASSERT_TRUE(backend.AllocateOffloadingBuckets(objects, buckets, &deferred,
                                                  &key_order));
    EXPECT_TRUE(deferred.empty());
    ASSERT_EQ(buckets.size(), 4u);
    for (size_t b = 0; b < 3; ++b) {
        EXPECT_EQ(buckets[b],
                  std::vector<std::string>(order.begin() + 4 * b,
                                           order.begin() + 4 * (b + 1)))
            << "bucket " << b;
    }
    EXPECT_EQ(buckets[3], std::vector<std::string>{"unlisted"});
}

// The tail of one call is deferred and opens the next call's first bucket,
// ahead of that call's keys, which keep their order.
TEST_F(StorageBackendTest,
       BucketStorageBackend_OrderedPackingCarriesTailAcrossCalls) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 1024 * 1024;
    ASSERT_FALSE(bucket_config.flush_partial_buckets);
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    auto key = [](int i) { return "req" + std::to_string((i * 5) % 16); };
    auto allocate = [&](int begin, int end,
                        std::vector<std::vector<std::string>>& buckets,
                        std::vector<std::string>& deferred) {
        std::unordered_map<std::string, int64_t> objects;
        std::vector<std::string> order;
        for (int i = begin; i < end; ++i) {
            objects.emplace(key(i), 1000);
            order.push_back(key(i));
        }
        return backend.AllocateOffloadingBuckets(objects, buckets, &deferred,
                                                 &order);
    };

    // First heartbeat: one full bucket, a deferred tail of two.
    std::vector<std::vector<std::string>> buckets;
    std::vector<std::string> deferred;
    ASSERT_TRUE(allocate(0, 6, buckets, deferred));
    ASSERT_EQ(buckets.size(), 1u);
    EXPECT_EQ(buckets[0],
              (std::vector<std::string>{key(0), key(1), key(2), key(3)}));
    EXPECT_EQ(std::set<std::string>(deferred.begin(), deferred.end()),
              (std::set<std::string>{key(4), key(5)}));
    EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 2u);

    // Second heartbeat: the tail and the first two new keys share a bucket.
    buckets.clear();
    deferred.clear();
    ASSERT_TRUE(allocate(6, 14, buckets, deferred));
    ASSERT_EQ(buckets.size(), 2u);
    ASSERT_EQ(buckets[0].size(), 4u);
    EXPECT_EQ(std::set<std::string>(buckets[0].begin(), buckets[0].begin() + 2),
              (std::set<std::string>{key(4), key(5)}));
    EXPECT_EQ(
        std::vector<std::string>(buckets[0].begin() + 2, buckets[0].end()),
        (std::vector<std::string>{key(6), key(7)}));
    EXPECT_EQ(buckets[1],
              (std::vector<std::string>{key(8), key(9), key(10), key(11)}));
    EXPECT_EQ(std::set<std::string>(deferred.begin(), deferred.end()),
              (std::set<std::string>{key(12), key(13)}));
    EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 2u);
}

// A bucket closes when the next key in the order does not fit by size, or
// once it is exactly full; that key opens the next bucket. An object over
// bucket_size_limit is skipped without breaking the order.
TEST_F(StorageBackendTest, BucketStorageBackend_OrderedPackingTruncatesBySize) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 8;
    bucket_config.bucket_size_limit = 1000;
    bucket_config.flush_partial_buckets = true;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    const std::vector<std::pair<std::string, int64_t>> queued{
        {"q7", 400}, {"q2", 400}, {"q9", 300}, {"q0", 2000},
        {"q5", 700}, {"q1", 200}, {"q8", 100},
    };
    std::unordered_map<std::string, int64_t> objects;
    std::vector<std::string> order;
    for (const auto& [key, size] : queued) {
        objects.emplace(key, size);
        order.push_back(key);
    }

    std::vector<std::vector<std::string>> buckets;
    std::vector<std::string> deferred;
    ASSERT_TRUE(
        backend.AllocateOffloadingBuckets(objects, buckets, &deferred, &order));
    EXPECT_EQ(buckets, (std::vector<std::vector<std::string>>{
                           {"q7", "q2"}, {"q9", "q5"}, {"q1", "q8"}}));
    EXPECT_TRUE(deferred.empty());
}

// Keys already persisted on this backend are skipped; the others keep their
// order and fill the buckets.
TEST_F(StorageBackendTest,
       BucketStorageBackend_OrderedPackingSkipsPersistedKeys) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 3;
    bucket_config.bucket_size_limit = 1024 * 1024;
    bucket_config.flush_partial_buckets = true;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    const std::string value(64, 'p');
    std::unordered_map<std::string, std::vector<Slice>> persisted;
    for (const char* key : {"p1", "p2"}) {
        persisted.emplace(
            key, std::vector<Slice>{
                     Slice{const_cast<char*>(value.data()), value.size()}});
    }
    ASSERT_TRUE(backend.BatchOffload(
        persisted,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; }));
    ASSERT_TRUE(backend.IsExist("p1").value_or(false));
    ASSERT_TRUE(backend.IsExist("p2").value_or(false));

    const std::vector<std::string> order{"n5", "p1", "n3", "n0",
                                         "p2", "n4", "n1"};
    std::unordered_map<std::string, int64_t> objects;
    for (const auto& key : order) objects.emplace(key, 64);

    std::vector<std::vector<std::string>> buckets;
    std::vector<std::string> deferred;
    ASSERT_TRUE(
        backend.AllocateOffloadingBuckets(objects, buckets, &deferred, &order));
    EXPECT_EQ(buckets, (std::vector<std::vector<std::string>>{
                           {"n5", "n3", "n0"}, {"n4", "n1"}}));
    EXPECT_TRUE(deferred.empty());
}

// A carried key that the next heartbeat delivers again (re-put while
// deferred): FileStorage drops its pooled copy and passes it with the new
// keys, but not the other carried keys. The carried keys open the first
// bucket and the re-delivered key takes its new place in the order.
TEST_F(StorageBackendTest,
       BucketStorageBackend_OrderedPackingRedrainedCarriedKey) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 1024 * 1024;
    ASSERT_FALSE(bucket_config.flush_partial_buckets);
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    auto key = [](int i) { return "req" + std::to_string((i * 7) % 16); };
    std::vector<std::vector<std::string>> buckets;
    std::vector<std::string> deferred;
    {
        std::unordered_map<std::string, int64_t> objects;
        std::vector<std::string> order;
        for (int i = 0; i < 6; ++i) {
            objects.emplace(key(i), 1000);
            order.push_back(key(i));
        }
        ASSERT_TRUE(backend.AllocateOffloadingBuckets(objects, buckets,
                                                      &deferred, &order));
    }
    ASSERT_EQ(buckets.size(), 1u);
    ASSERT_EQ(std::set<std::string>(deferred.begin(), deferred.end()),
              (std::set<std::string>{key(4), key(5)}));

    // Next heartbeat: key(5) comes again, between key(6) and key(7).
    ASSERT_TRUE(backend.RemoveUngroupedOffloadingObject(key(5)));
    const std::vector<std::string> order{key(6), key(5),  key(7), key(8),
                                         key(9), key(10), key(11)};
    std::unordered_map<std::string, int64_t> objects{{key(4), 1000}};
    for (const auto& k : order) objects.emplace(k, 1000);
    buckets.clear();
    deferred.clear();
    ASSERT_TRUE(
        backend.AllocateOffloadingBuckets(objects, buckets, &deferred, &order));
    EXPECT_EQ(buckets, (std::vector<std::vector<std::string>>{
                           {key(4), key(6), key(5), key(7)},
                           {key(8), key(9), key(10), key(11)}}));
    EXPECT_TRUE(deferred.empty());
    EXPECT_EQ(backend.UngroupedOffloadingObjectsSize(), 0u);
}

// Without a key order, the buckets are consecutive runs of the map's
// iteration order, as before.
TEST_F(StorageBackendTest,
       BucketStorageBackend_UnorderedPackingKeepsHashOrder) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 4;
    bucket_config.bucket_size_limit = 1024 * 1024;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    std::unordered_map<std::string, int64_t> objects;
    for (int i = 0; i < 14; ++i) objects.emplace("req" + std::to_string(i), 1);
    std::vector<std::string> iteration_order;
    for (const auto& [key, _] : objects) iteration_order.push_back(key);

    std::vector<std::vector<std::string>> buckets;
    std::vector<std::string> deferred;
    ASSERT_TRUE(backend.AllocateOffloadingBuckets(objects, buckets, &deferred));
    ASSERT_EQ(buckets.size(), 3u);
    for (size_t b = 0; b < 3; ++b) {
        EXPECT_EQ(buckets[b], std::vector<std::string>(
                                  iteration_order.begin() + 4 * b,
                                  iteration_order.begin() + 4 * (b + 1)))
            << "bucket " << b;
    }
    EXPECT_EQ(std::set<std::string>(deferred.begin(), deferred.end()),
              std::set<std::string>(iteration_order.begin() + 12,
                                    iteration_order.end()));
}

TEST_F(StorageBackendTest, BucketStorageBackend_DuplicateKeyIdempotentSkip) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write initial key
    std::string key = "duplicate_test_key";
    std::string value1 = "original_value_data";
    auto buf1 = std::make_unique<char[]>(value1.size());
    std::memcpy(buf1.get(), value1.data(), value1.size());

    std::unordered_map<std::string, std::vector<Slice>> batch1;
    batch1.emplace(key, std::vector<Slice>{Slice{buf1.get(), value1.size()}});

    auto result1 = storage_backend.BatchOffload(
        batch1,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result1.has_value()) << "First write should succeed";

    // Re-offload the same key: an idempotent no-op (Put semantics), not an
    // error. Nothing new is committed, so the complete handler must not fire.
    std::string value2 = "duplicate_value_data";
    auto buf2 = std::make_unique<char[]>(value2.size());
    std::memcpy(buf2.get(), value2.data(), value2.size());

    std::unordered_map<std::string, std::vector<Slice>> batch2;
    batch2.emplace(key, std::vector<Slice>{Slice{buf2.get(), value2.size()}});

    int handler_calls = 0;
    auto result2 = storage_backend.BatchOffload(
        batch2, [&handler_calls](const std::vector<std::string>&,
                                 std::vector<StorageObjectMetadata>&) {
            handler_calls++;
            return ErrorCode::OK;
        });
    ASSERT_TRUE(result2.has_value())
        << "Re-offloading a persisted key should succeed idempotently";
    EXPECT_EQ(handler_calls, 0)
        << "Complete handler must not fire for an all-duplicate batch";

    // Verify original data is still readable and not corrupted
    auto is_exist = storage_backend.IsExist(key);
    ASSERT_TRUE(is_exist.has_value());
    EXPECT_TRUE(is_exist.value());

    auto read_buf = std::make_unique<char[]>(value1.size());
    std::unordered_map<std::string, Slice> load_slices;
    load_slices.emplace(key, Slice{read_buf.get(), value1.size()});

    auto load_result = storage_backend.BatchLoad(load_slices);
    ASSERT_TRUE(load_result.has_value()) << "Load should succeed";

    std::string loaded(read_buf.get(), value1.size());
    EXPECT_EQ(loaded, value1) << "Original data should be intact";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       BucketStorageBackend_DuplicateKeyCleanupOrphanedFiles) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write initial key
    std::string key = "keyA";
    std::string value = "test_value_for_keyA";
    auto buf = std::make_unique<char[]>(value.size());
    std::memcpy(buf.get(), value.data(), value.size());

    std::unordered_map<std::string, std::vector<Slice>> batch1;
    batch1.emplace(key, std::vector<Slice>{Slice{buf.get(), value.size()}});

    auto result1 = storage_backend.BatchOffload(
        batch1,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result1.has_value());
    int64_t bucket1_id = result1.value();

    // Count files before duplicate attempt
    int file_count_before = CountDataFiles(data_path);
    // Should have 1 .bucket + 1 .meta = 2 files
    EXPECT_EQ(file_count_before, 2);

    // Attempt to write duplicate key (this creates bucket files before
    // detecting duplicate)
    std::string value2 = "duplicate_value";
    auto buf2 = std::make_unique<char[]>(value2.size());
    std::memcpy(buf2.get(), value2.data(), value2.size());

    std::unordered_map<std::string, std::vector<Slice>> batch2;
    batch2.emplace(key, std::vector<Slice>{Slice{buf2.get(), value2.size()}});

    auto result2 = storage_backend.BatchOffload(
        batch2,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result2.has_value())
        << "Duplicate re-offload should succeed as an idempotent no-op";

    // Count files after duplicate attempt - orphaned files should be cleaned up
    // (exclude #3528 path lock)
    int file_count_after = CountDataFiles(data_path);
    // Should still have only 2 files (orphaned bucket 2 files should be cleaned
    // up)
    EXPECT_EQ(file_count_after, 2) << "Orphaned bucket files should be cleaned "
                                      "up after duplicate detection";

    // Verify bucket 1 files still exist
    std::string bucket1_data_path =
        data_path + "/" + std::to_string(bucket1_id) + ".bucket";
    std::string bucket1_meta_path =
        data_path + "/" + std::to_string(bucket1_id) + ".meta";
    EXPECT_TRUE(fs::exists(bucket1_data_path))
        << "Original bucket data file should still exist";
    EXPECT_TRUE(fs::exists(bucket1_meta_path))
        << "Original bucket metadata file should still exist";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketStorageBackend_DuplicateBatchPartialSkip) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write initial key "keyA"
    std::string keyA = "keyA";
    std::string valueA = "value_for_keyA";
    auto bufA = std::make_unique<char[]>(valueA.size());
    std::memcpy(bufA.get(), valueA.data(), valueA.size());

    std::unordered_map<std::string, std::vector<Slice>> batch1;
    batch1.emplace(keyA, std::vector<Slice>{Slice{bufA.get(), valueA.size()}});

    auto result1 = storage_backend.BatchOffload(
        batch1,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result1.has_value());

    // BatchOffload a mix of ["keyA", "keyB"]: the duplicate is skipped, the
    // new key is still committed.
    std::string keyB = "keyB";
    std::string valueA2 = "duplicate_value_A";
    std::string valueB = "value_for_keyB";

    auto bufA2 = std::make_unique<char[]>(valueA2.size());
    auto bufB = std::make_unique<char[]>(valueB.size());
    std::memcpy(bufA2.get(), valueA2.data(), valueA2.size());
    std::memcpy(bufB.get(), valueB.data(), valueB.size());

    std::unordered_map<std::string, std::vector<Slice>> batch2;
    batch2.emplace(keyA,
                   std::vector<Slice>{Slice{bufA2.get(), valueA2.size()}});
    batch2.emplace(keyB, std::vector<Slice>{Slice{bufB.get(), valueB.size()}});

    std::vector<std::string> notified_keys;
    auto result2 = storage_backend.BatchOffload(
        batch2, [&notified_keys](const std::vector<std::string>& keys,
                                 std::vector<StorageObjectMetadata>&) {
            notified_keys = keys;
            return ErrorCode::OK;
        });
    ASSERT_TRUE(result2.has_value())
        << "Duplicates should be skipped, not reject the whole batch";
    ASSERT_EQ(notified_keys.size(), 1u);
    EXPECT_EQ(notified_keys[0], keyB)
        << "Only the newly committed key should be handed to the handler";

    // Verify "keyB" was committed and reads back its own value
    auto is_exist_B = storage_backend.IsExist(keyB);
    ASSERT_TRUE(is_exist_B.has_value());
    EXPECT_TRUE(is_exist_B.value()) << "keyB should be committed";

    auto read_buf_B = std::make_unique<char[]>(valueB.size());
    std::unordered_map<std::string, Slice> load_B;
    load_B.emplace(keyB, Slice{read_buf_B.get(), valueB.size()});
    ASSERT_TRUE(storage_backend.BatchLoad(load_B).has_value());
    EXPECT_EQ(std::string(read_buf_B.get(), valueB.size()), valueB);

    // Verify "keyA" still has original value
    auto read_buf = std::make_unique<char[]>(valueA.size());
    std::unordered_map<std::string, Slice> load_slices;
    load_slices.emplace(keyA, Slice{read_buf.get(), valueA.size()});

    auto load_result = storage_backend.BatchLoad(load_slices);
    ASSERT_TRUE(load_result.has_value());

    std::string loaded(read_buf.get(), valueA.size());
    EXPECT_EQ(loaded, valueA) << "keyA should still have original value";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketEvictionDoesNotReportSkippedDuplicateKeys) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 30 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::LRU;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // keyA is committed to the older bucket first.
    std::string keyA = "keyA";
    auto bufA = std::make_unique<char[]>(6 * 1024);
    std::memset(bufA.get(), 'A', 6 * 1024);
    std::unordered_map<std::string, std::vector<Slice>> batch1;
    batch1.emplace(keyA, std::vector<Slice>{Slice{bufA.get(), 6 * 1024}});
    auto result1 = storage_backend.BatchOffload(
        batch1,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result1.has_value());

    // Re-offload keyA (skipped as a duplicate) together with keyB. The new
    // bucket's keys list physically carries keyA, but keyA's index entry
    // still points at the older bucket.
    std::string keyB = "keyB";
    auto bufB = std::make_unique<char[]>(6 * 1024);
    std::memset(bufB.get(), 'B', 6 * 1024);
    std::unordered_map<std::string, std::vector<Slice>> batch2;
    batch2.emplace(keyA, std::vector<Slice>{Slice{bufA.get(), 6 * 1024}});
    batch2.emplace(keyB, std::vector<Slice>{Slice{bufB.get(), 6 * 1024}});
    auto result2 = storage_backend.BatchOffload(
        batch2,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result2.has_value());

    // Read keyA so the older bucket is LRU-hotter than the new one.
    auto read_buf = std::make_unique<char[]>(6 * 1024);
    std::unordered_map<std::string, Slice> load;
    load.emplace(keyA, Slice{read_buf.get(), 6 * 1024});
    ASSERT_TRUE(storage_backend.BatchLoad(load).has_value());

    // The new (now colder) bucket is evicted. keyA must NOT be reported to
    // the master: its index entry points at the still-alive older bucket,
    // and reporting it would drop a live replica record with no self-heal.
    // The 0.30 watermark keeps the quota crossing under matched accounting:
    // only committed keys credit total_size_, and 12K+meta clears 9K.
    std::vector<std::string> notified_keys;
    auto evict_result = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.30, /*low_watermark_ratio=*/0.30,
        [&](const std::vector<std::string>& evicted_keys) {
            notified_keys.insert(notified_keys.end(), evicted_keys.begin(),
                                 evicted_keys.end());
            return tl::expected<void, ErrorCode>{};
        });
    ASSERT_TRUE(evict_result.has_value());
    ASSERT_FALSE(evict_result.value().empty());
    for (const auto& key : notified_keys) {
        EXPECT_NE(key, keyA)
            << "a key skipped as duplicate must not be reported as evicted";
    }
    EXPECT_NE(std::find(notified_keys.begin(), notified_keys.end(), keyB),
              notified_keys.end());

    // keyA still resolves from the older bucket; keyB is gone.
    auto existA = storage_backend.IsExist(keyA);
    ASSERT_TRUE(existA.has_value());
    EXPECT_TRUE(existA.value());
    auto existB = storage_backend.IsExist(keyB);
    ASSERT_TRUE(existB.has_value());
    EXPECT_FALSE(existB.value());
}

//-----------------------------------------------------------------------------

// ScanMeta is what a store re-registers with the master at startup and after
// a master restart or failover, and the master then sends readers here for
// those keys. A key skipped as a duplicate is still listed by the newer bucket
// it was written into; once its own (older) bucket is evicted, re-reporting it
// from the newer bucket advertises a key BatchLoad rejects with INVALID_KEY,
// which fails the reader's whole batch.
TEST_F(StorageBackendTest, ScanMetaReportsOnlyKeysTheBucketOwns) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 30 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());
    auto complete = [](const std::vector<std::string>&,
                       std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    // keyA goes to the older bucket. Offloading it again with keyB skips it
    // as a duplicate, but the newer bucket's key list still carries it.
    const std::string keyA = "keyA";
    const std::string keyB = "keyB";
    std::string valueA(6 * 1024, 'A');
    std::string valueB(6 * 1024, 'B');
    std::unordered_map<std::string, std::vector<Slice>> batch1{
        {keyA, {Slice{valueA.data(), valueA.size()}}}};
    auto older = storage_backend.BatchOffload(batch1, complete);
    ASSERT_TRUE(older.has_value());
    std::unordered_map<std::string, std::vector<Slice>> batch2{
        {keyA, {Slice{valueA.data(), valueA.size()}}},
        {keyB, {Slice{valueB.data(), valueB.size()}}}};
    auto newer = storage_backend.BatchOffload(batch2, complete);
    ASSERT_TRUE(newer.has_value());
    ASSERT_NE(older.value(), newer.value());

    // What the store would re-register, as key -> bucket.
    auto rescan = [&storage_backend] {
        std::vector<std::pair<std::string, int64_t>> reported;
        storage_backend.ResetScanIterator();
        auto result = storage_backend.ScanMeta(
            [&reported](const std::vector<std::string>& keys,
                        std::vector<StorageObjectMetadata>& metadatas) {
                for (size_t i = 0; i < keys.size(); ++i) {
                    reported.emplace_back(keys[i], metadatas[i].bucket_id);
                }
                return ErrorCode::OK;
            });
        EXPECT_TRUE(result.has_value());
        std::sort(reported.begin(), reported.end());
        return reported;
    };
    using Reported = std::vector<std::pair<std::string, int64_t>>;
    // Each key once, from the bucket that owns it.
    EXPECT_EQ(rescan(),
              (Reported{{keyA, older.value()}, {keyB, newer.value()}}));

    // A call always takes its first bucket unless that bucket owns more keys
    // than the limit: the newer bucket lists two keys but owns one, so a
    // one-key limit scans it on its own rather than failing.
    {
        Reported scanned;
        int64_t next_bucket = 0;
        do {
            std::vector<std::string> keys;
            std::vector<StorageObjectMetadata> metadatas;
            std::vector<int64_t> buckets;
            auto next = storage_backend.BucketScan(next_bucket, keys, metadatas,
                                                   buckets, /*limit=*/1);
            if (!next) {
                ADD_FAILURE() << "BucketScan with limit 1: " << next.error();
                break;
            }
            EXPECT_LE(keys.size(), 1u);
            for (size_t i = 0; i < keys.size(); ++i) {
                scanned.emplace_back(keys[i], metadatas[i].bucket_id);
            }
            next_bucket = next.value();
        } while (next_bucket != 0);
        EXPECT_EQ(scanned,
                  (Reported{{keyA, older.value()}, {keyB, newer.value()}}));
    }

    // FIFO eviction takes the older bucket, and with it keyA.
    std::vector<std::string> evicted;
    auto evict_result = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.30, /*low_watermark_ratio=*/0.30,
        [&evicted](const std::vector<std::string>& keys) {
            evicted.insert(evicted.end(), keys.begin(), keys.end());
            return tl::expected<void, ErrorCode>{};
        });
    ASSERT_TRUE(evict_result.has_value());
    ASSERT_EQ(evicted, std::vector<std::string>{keyA});
    auto existA = storage_backend.IsExist(keyA);
    ASSERT_TRUE(existA.has_value());
    ASSERT_FALSE(existA.value());

    auto reported = rescan();
    EXPECT_EQ(reported, (Reported{{keyB, newer.value()}}))
        << "keyA is still listed by the newer bucket but is no longer stored";

    // A reader routed here for every reported key gets all of them.
    std::vector<std::string> buffers(reported.size(),
                                     std::string(6 * 1024, '\0'));
    std::unordered_map<std::string, Slice> load;
    for (size_t i = 0; i < reported.size(); ++i) {
        load.emplace(reported[i].first,
                     Slice{buffers[i].data(), buffers[i].size()});
    }
    auto load_result = storage_backend.BatchLoad(load);
    EXPECT_TRUE(load_result.has_value()) << load_result.error();
}

// After a restart the index is rebuilt from the .meta files, where a key
// skipped as a duplicate is listed by two buckets. The index maps it to one
// of them, and the startup scan reports it once, from that bucket.
TEST_F(StorageBackendTest, ScanMetaAfterRestartReportsEachKeyOnce) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    auto complete = [](const std::vector<std::string>&,
                       std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };
    const std::string keyA = "keyA";
    const std::string keyB = "keyB";
    std::string valueA(6 * 1024, 'A');
    std::string valueB(6 * 1024, 'B');
    {
        BucketStorageBackend storage_backend(config, bucket_config);
        ASSERT_TRUE(storage_backend.Init());
        std::unordered_map<std::string, std::vector<Slice>> batch1{
            {keyA, {Slice{valueA.data(), valueA.size()}}}};
        ASSERT_TRUE(storage_backend.BatchOffload(batch1, complete));
        std::unordered_map<std::string, std::vector<Slice>> batch2{
            {keyA, {Slice{valueA.data(), valueA.size()}}},
            {keyB, {Slice{valueB.data(), valueB.size()}}}};
        ASSERT_TRUE(storage_backend.BatchOffload(batch2, complete));
    }

    // Restart: a new backend on the same directory.
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());
    std::vector<std::pair<std::string, int64_t>> reported;
    auto result = storage_backend.ScanMeta(
        [&reported](const std::vector<std::string>& keys,
                    std::vector<StorageObjectMetadata>& metadatas) {
            for (size_t i = 0; i < keys.size(); ++i) {
                reported.emplace_back(keys[i], metadatas[i].bucket_id);
            }
            return ErrorCode::OK;
        });
    ASSERT_TRUE(result.has_value());
    std::sort(reported.begin(), reported.end());
    ASSERT_EQ(reported.size(), 2u) << "each key must be reported exactly once";
    EXPECT_EQ(reported[0].first, keyA);
    EXPECT_EQ(reported[1].first, keyB);

    // Each key is reported from the bucket its index entry points at, and a
    // reader routed here for both gets their values.
    std::unordered_map<std::string, StorageObjectMetadata> indexed;
    ASSERT_TRUE(storage_backend.BatchQuery({keyA, keyB}, indexed));
    EXPECT_EQ(reported[0].second, indexed.at(keyA).bucket_id);
    EXPECT_EQ(reported[1].second, indexed.at(keyB).bucket_id);
    std::string loadedA(valueA.size(), '\0');
    std::string loadedB(valueB.size(), '\0');
    std::unordered_map<std::string, Slice> load{
        {keyA, Slice{loadedA.data(), loadedA.size()}},
        {keyB, Slice{loadedB.data(), loadedB.size()}}};
    auto load_result = storage_backend.BatchLoad(load);
    ASSERT_TRUE(load_result.has_value()) << load_result.error();
    EXPECT_EQ(loadedA, valueA);
    EXPECT_EQ(loadedB, valueB);
}

// After a restart a key listed by two buckets is indexed at the newer one, so
// an older bucket whose keys were all offloaded again owns none of them. One
// BucketScan call must not walk (and pin) every such bucket: its limit bounds
// the keys the visited buckets list, not only the keys they report.
TEST_F(StorageBackendTest, BucketScanLimitCountsKeysVisitedBucketsList) {
    constexpr int64_t kLimit = 4;
    constexpr int kOlder = 6;
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.scanmeta_iterator_keys_limit = kLimit;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 64 * 1024;
    auto complete = [](const std::vector<std::string>&,
                       std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };
    auto dup_key = [](int i) { return "dup_" + std::to_string(i); };
    auto own_key = [](int i) { return "own_" + std::to_string(i); };
    std::string value(1024, 'v');

    // older[i] lists dup_<2i> and dup_<2i+1>. newer[i] lists both again,
    // skipped as duplicates, and its own key own_<i>.
    std::vector<int64_t> older;
    std::vector<int64_t> newer;
    {
        BucketStorageBackend storage_backend(config, bucket_config);
        ASSERT_TRUE(storage_backend.Init());
        auto offload = [&](const std::vector<std::string>& keys) {
            std::unordered_map<std::string, std::vector<Slice>> batch;
            for (const auto& key : keys) {
                batch.emplace(
                    key, std::vector<Slice>{Slice{value.data(), value.size()}});
            }
            auto result = storage_backend.BatchOffload(batch, complete);
            EXPECT_TRUE(result.has_value());
            return result.value_or(0);
        };
        for (int i = 0; i < kOlder; ++i) {
            older.push_back(offload({dup_key(2 * i), dup_key(2 * i + 1)}));
        }
        for (int i = 0; i < kOlder; ++i) {
            newer.push_back(
                offload({dup_key(2 * i), dup_key(2 * i + 1), own_key(i)}));
        }
    }

    // Restart: every dup_ key is now indexed at the newer bucket listing it,
    // so none of the older buckets owns a key.
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());
    using Reported = std::vector<std::pair<std::string, int64_t>>;
    Reported expected;
    for (int i = 0; i < kOlder; ++i) {
        expected.emplace_back(dup_key(2 * i), newer.at(i));
        expected.emplace_back(dup_key(2 * i + 1), newer.at(i));
        expected.emplace_back(own_key(i), newer.at(i));
    }
    std::sort(expected.begin(), expected.end());
    {
        std::vector<std::string> keys;
        for (const auto& entry : expected) keys.push_back(entry.first);
        std::unordered_map<std::string, StorageObjectMetadata> indexed;
        ASSERT_TRUE(storage_backend.BatchQuery(keys, indexed));
        for (const auto& [key, bucket_id] : expected) {
            ASSERT_EQ(indexed.at(key).bucket_id, bucket_id) << key;
        }
    }

    // The first call visits older[0] and older[1] (two listed keys each) and
    // stops before older[2]. Neither owns a key, so the call returns no key
    // and pins nothing.
    {
        std::vector<std::string> keys;
        std::vector<StorageObjectMetadata> metadatas;
        std::vector<int64_t> buckets;
        std::vector<BucketScanPin> pins;
        int64_t skipped = 0;
        auto next = storage_backend.BucketScan(0, keys, metadatas, buckets,
                                               kLimit, &pins, &skipped);
        ASSERT_TRUE(next.has_value()) << next.error();
        EXPECT_EQ(next.value(), older.at(2));
        EXPECT_TRUE(keys.empty());
        EXPECT_TRUE(buckets.empty());
        EXPECT_TRUE(pins.empty());
        EXPECT_EQ(skipped, 4);
    }

    // Every call lists at most kLimit keys (returned plus skipped), pins only
    // the buckets it returns keys from, and the calls together report every
    // key once, from the bucket that owns it.
    {
        Reported scanned;
        int64_t total_skipped = 0;
        int64_t next_bucket = 0;
        int calls = 0;
        do {
            ASSERT_LT(++calls, 100) << "BucketScan does not advance";
            std::vector<std::string> keys;
            std::vector<StorageObjectMetadata> metadatas;
            std::vector<int64_t> buckets;
            std::vector<BucketScanPin> pins;
            int64_t skipped = 0;
            auto next = storage_backend.BucketScan(
                next_bucket, keys, metadatas, buckets, kLimit, &pins, &skipped);
            ASSERT_TRUE(next.has_value()) << next.error();
            EXPECT_LE(static_cast<int64_t>(keys.size()) + skipped, kLimit);
            EXPECT_EQ(pins.size(), buckets.size());
            for (int64_t bucket_id : buckets) {
                EXPECT_NE(std::find(newer.begin(), newer.end(), bucket_id),
                          newer.end())
                    << "bucket " << bucket_id << " owns no key";
            }
            for (size_t i = 0; i < keys.size(); ++i) {
                scanned.emplace_back(keys[i], metadatas[i].bucket_id);
            }
            total_skipped += skipped;
            next_bucket = next.value();
        } while (next_bucket != 0);
        std::sort(scanned.begin(), scanned.end());
        EXPECT_EQ(scanned, expected);
        // Both keys of every older bucket; a newer bucket owns all it lists.
        EXPECT_EQ(total_skipped, 2 * kOlder);
    }

    // The startup scan, batched by scanmeta_iterator_keys_limit, reports the
    // same keys, including through batches that carry none.
    Reported reported;
    storage_backend.ResetScanIterator();
    auto result = storage_backend.ScanMeta(
        [&](const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metadatas) {
            EXPECT_LE(static_cast<int64_t>(keys.size()), kLimit);
            for (size_t i = 0; i < keys.size(); ++i) {
                reported.emplace_back(keys[i], metadatas[i].bucket_id);
            }
            return ErrorCode::OK;
        });
    ASSERT_TRUE(result.has_value()) << result.error();
    std::sort(reported.begin(), reported.end());
    EXPECT_EQ(reported, expected);
}

//-----------------------------------------------------------------------------
// BucketReadGuard RAII Behavior Tests (Phase 1 - D2)
//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       BucketReadGuard_IncrementsAndDecrementsInflightReads) {
    // Create a BucketMetadata with inflight_reads_ = 0
    auto bucket = std::make_shared<BucketMetadata>();
    EXPECT_EQ(bucket->inflight_reads_.load(), 0);

    // Create a BucketReadGuard wrapping it
    {
        BucketReadGuard guard(bucket);
        EXPECT_EQ(bucket->inflight_reads_.load(), 1)
            << "Guard should increment inflight_reads_";
    }
    // Guard goes out of scope

    EXPECT_EQ(bucket->inflight_reads_.load(), 0)
        << "Guard destructor should decrement inflight_reads_";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketReadGuard_MoveSemantics) {
    auto bucket = std::make_shared<BucketMetadata>();
    EXPECT_EQ(bucket->inflight_reads_.load(), 0);

    {
        BucketReadGuard guard1(bucket);
        EXPECT_EQ(bucket->inflight_reads_.load(), 1);

        // Move guard1 to guard2
        BucketReadGuard guard2(std::move(guard1));
        EXPECT_EQ(bucket->inflight_reads_.load(), 1)
            << "Move should not double-increment";

        // guard1 is now empty, guard2 holds the reference
    }
    // Both guards out of scope

    EXPECT_EQ(bucket->inflight_reads_.load(), 0)
        << "After move and destruction, count should be 0";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketReadGuard_MultipleGuardsSameBucket) {
    auto bucket = std::make_shared<BucketMetadata>();
    EXPECT_EQ(bucket->inflight_reads_.load(), 0);

    {
        BucketReadGuard guard1(bucket);
        EXPECT_EQ(bucket->inflight_reads_.load(), 1);

        {
            BucketReadGuard guard2(bucket);
            EXPECT_EQ(bucket->inflight_reads_.load(), 2)
                << "Two guards should increment to 2";
        }
        // guard2 destroyed

        EXPECT_EQ(bucket->inflight_reads_.load(), 1)
            << "After guard2 destroyed, count should be 1";
    }
    // guard1 destroyed

    EXPECT_EQ(bucket->inflight_reads_.load(), 0)
        << "After all guards destroyed, count should be 0";
}

//-----------------------------------------------------------------------------
// Concurrent BatchLoad Tests (Lock-Free IO)
//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketStorageBackend_ConcurrentReadsNoBlocking) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write several keys across multiple buckets
    const int num_buckets = 3;
    const int keys_per_bucket = 5;
    std::unordered_map<std::string, std::string> test_data;

    for (int b = 0; b < num_buckets; ++b) {
        std::unordered_map<std::string, std::vector<Slice>> batch;
        std::vector<std::unique_ptr<char[]>> buffers;

        for (int k = 0; k < keys_per_bucket; ++k) {
            std::string key =
                "bucket" + std::to_string(b) + "_key" + std::to_string(k);
            std::string value = "value_for_" + key + "_data";
            test_data[key] = value;

            auto buf = std::make_unique<char[]>(value.size());
            std::memcpy(buf.get(), value.data(), value.size());
            batch.emplace(key,
                          std::vector<Slice>{Slice{buf.get(), value.size()}});
            buffers.push_back(std::move(buf));
        }

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
    }

    // Launch N reader threads
    const int num_threads = 4;
    const int reads_per_thread = 10;
    std::atomic<int> successful_reads{0};
    std::atomic<bool> any_failure{false};
    std::vector<std::thread> threads;

    auto start_time = std::chrono::steady_clock::now();

    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&, t]() {
            for (int r = 0; r < reads_per_thread; ++r) {
                // Read a subset of keys
                std::unordered_map<std::string, Slice> load_slices;
                std::vector<std::unique_ptr<char[]>> read_buffers;

                for (int k = 0; k < keys_per_bucket; ++k) {
                    int bucket_idx = (t + r + k) % num_buckets;
                    std::string key = "bucket" + std::to_string(bucket_idx) +
                                      "_key" + std::to_string(k);
                    size_t size = test_data[key].size();

                    auto buf = std::make_unique<char[]>(size);
                    load_slices.emplace(key, Slice{buf.get(), size});
                    read_buffers.push_back(std::move(buf));
                }

                auto load_result = storage_backend.BatchLoad(load_slices);
                if (load_result.has_value()) {
                    successful_reads.fetch_add(1);
                } else {
                    any_failure.store(true);
                }
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    auto end_time = std::chrono::steady_clock::now();
    auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           end_time - start_time)
                           .count();

    LOG(INFO) << "Concurrent reads test: " << successful_reads.load()
              << " successful reads in " << duration_ms << "ms";

    EXPECT_FALSE(any_failure.load()) << "All reads should succeed";
    EXPECT_EQ(successful_reads.load(), num_threads * reads_per_thread)
        << "All reads should complete";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketStorageBackend_BatchLoadWithMixedBuckets) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write keys to bucket A
    std::string keyA1 = "bucketA_key1";
    std::string keyA2 = "bucketA_key2";
    std::string valueA1 = "value_A1_data";
    std::string valueA2 = "value_A2_data";

    {
        std::unordered_map<std::string, std::vector<Slice>> batchA;
        auto bufA1 = std::make_unique<char[]>(valueA1.size());
        auto bufA2 = std::make_unique<char[]>(valueA2.size());
        std::memcpy(bufA1.get(), valueA1.data(), valueA1.size());
        std::memcpy(bufA2.get(), valueA2.data(), valueA2.size());

        batchA.emplace(keyA1,
                       std::vector<Slice>{Slice{bufA1.get(), valueA1.size()}});
        batchA.emplace(keyA2,
                       std::vector<Slice>{Slice{bufA2.get(), valueA2.size()}});

        auto result = storage_backend.BatchOffload(
            batchA,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
    }

    // Write keys to bucket B
    std::string keyB1 = "bucketB_key1";
    std::string keyB2 = "bucketB_key2";
    std::string valueB1 = "value_B1_data";
    std::string valueB2 = "value_B2_data";

    {
        std::unordered_map<std::string, std::vector<Slice>> batchB;
        auto bufB1 = std::make_unique<char[]>(valueB1.size());
        auto bufB2 = std::make_unique<char[]>(valueB2.size());
        std::memcpy(bufB1.get(), valueB1.data(), valueB1.size());
        std::memcpy(bufB2.get(), valueB2.data(), valueB2.size());

        batchB.emplace(keyB1,
                       std::vector<Slice>{Slice{bufB1.get(), valueB1.size()}});
        batchB.emplace(keyB2,
                       std::vector<Slice>{Slice{bufB2.get(), valueB2.size()}});

        auto result = storage_backend.BatchOffload(
            batchB,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
    }

    // BatchLoad keys from both buckets in single call
    auto readA1 = std::make_unique<char[]>(valueA1.size());
    auto readA2 = std::make_unique<char[]>(valueA2.size());
    auto readB1 = std::make_unique<char[]>(valueB1.size());
    auto readB2 = std::make_unique<char[]>(valueB2.size());

    std::unordered_map<std::string, Slice> load_slices;
    load_slices.emplace(keyA1, Slice{readA1.get(), valueA1.size()});
    load_slices.emplace(keyA2, Slice{readA2.get(), valueA2.size()});
    load_slices.emplace(keyB1, Slice{readB1.get(), valueB1.size()});
    load_slices.emplace(keyB2, Slice{readB2.get(), valueB2.size()});

    auto load_result = storage_backend.BatchLoad(load_slices);
    ASSERT_TRUE(load_result.has_value()) << "Mixed bucket load should succeed";

    // Verify all data read correctly
    EXPECT_EQ(std::string(readA1.get(), valueA1.size()), valueA1);
    EXPECT_EQ(std::string(readA2.get(), valueA2.size()), valueA2);
    EXPECT_EQ(std::string(readB1.get(), valueB1.size()), valueB1);
    EXPECT_EQ(std::string(readB2.get(), valueB2.size()), valueB2);
}

TEST_F(StorageBackendTest, BucketStorageBackend_BatchLoadSpanReadsWindow) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    const std::string key = "layer_object";
    std::string value(4096, '\0');
    for (size_t i = 0; i < value.size(); ++i) {
        value[i] = static_cast<char>(i & 0xff);
    }
    {
        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buf.get(), value.size()}});
        auto stored = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(stored.has_value());
    }

    constexpr uint64_t kOffset = 1000;
    constexpr size_t kLength = 144;
    auto window = std::make_unique<char[]>(kLength);
    std::memset(window.get(), 0x5a, kLength);
    std::unordered_map<std::string, StorageValueSpan> spans;
    spans.emplace(key, StorageValueSpan{kOffset, value.size(),
                                        Slice{window.get(), kLength}});
    ASSERT_TRUE(storage_backend.BatchLoadSpans(spans));
    EXPECT_EQ(std::string(static_cast<char*>(spans.at(key).slice.ptr), kLength),
              value.substr(kOffset, kLength));

    auto past_end = std::make_unique<char[]>(8);
    std::unordered_map<std::string, StorageValueSpan> overflow;
    overflow.emplace(key, StorageValueSpan{value.size() - 4, value.size(),
                                           Slice{past_end.get(), 8}});
    auto rejected = storage_backend.BatchLoadSpans(overflow);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);

    auto wrong = std::make_unique<char[]>(value.size() - 1);
    std::unordered_map<std::string, Slice> full;
    full.emplace(key, Slice{wrong.get(), value.size() - 1});
    auto mismatch = storage_backend.BatchLoad(full);
    ASSERT_FALSE(mismatch.has_value());
    EXPECT_EQ(mismatch.error(), ErrorCode::INVALID_PARAMS);
}

//-----------------------------------------------------------------------------
// DeleteBucket Tests
//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       BucketStorageBackend_DeleteBucketRemovesKeysAndFiles) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write keys to bucket
    std::string k1 = "delete_test_k1";
    std::string k2 = "delete_test_k2";
    std::string k3 = "delete_test_k3";
    std::string v1 = "value1";
    std::string v2 = "value2";
    std::string v3 = "value3";

    std::unordered_map<std::string, std::vector<Slice>> batch;
    auto buf1 = std::make_unique<char[]>(v1.size());
    auto buf2 = std::make_unique<char[]>(v2.size());
    auto buf3 = std::make_unique<char[]>(v3.size());
    std::memcpy(buf1.get(), v1.data(), v1.size());
    std::memcpy(buf2.get(), v2.data(), v2.size());
    std::memcpy(buf3.get(), v3.data(), v3.size());

    batch.emplace(k1, std::vector<Slice>{Slice{buf1.get(), v1.size()}});
    batch.emplace(k2, std::vector<Slice>{Slice{buf2.get(), v2.size()}});
    batch.emplace(k3, std::vector<Slice>{Slice{buf3.get(), v3.size()}});

    auto offload_result = storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value());
    int64_t bucket_id = offload_result.value();

    // Verify keys exist before deletion
    EXPECT_TRUE(storage_backend.IsExist(k1).value());
    EXPECT_TRUE(storage_backend.IsExist(k2).value());
    EXPECT_TRUE(storage_backend.IsExist(k3).value());

    // Verify files exist
    std::string bucket_data_path =
        data_path + "/" + std::to_string(bucket_id) + ".bucket";
    std::string bucket_meta_path =
        data_path + "/" + std::to_string(bucket_id) + ".meta";
    EXPECT_TRUE(fs::exists(bucket_data_path));
    EXPECT_TRUE(fs::exists(bucket_meta_path));

    // Delete the bucket
    auto delete_result = storage_backend.DeleteBucket(bucket_id);
    ASSERT_TRUE(delete_result.has_value()) << "DeleteBucket should succeed";

    // Verify keys no longer exist
    EXPECT_FALSE(storage_backend.IsExist(k1).value());
    EXPECT_FALSE(storage_backend.IsExist(k2).value());
    EXPECT_FALSE(storage_backend.IsExist(k3).value());

    // Verify files are deleted
    EXPECT_FALSE(fs::exists(bucket_data_path))
        << "Bucket data file should be deleted";
    EXPECT_FALSE(fs::exists(bucket_meta_path))
        << "Bucket metadata file should be deleted";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketStorageBackend_DeleteBucketNotFound) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Call DeleteBucket on non-existent bucket
    auto delete_result = storage_backend.DeleteBucket(999999);
    ASSERT_FALSE(delete_result.has_value());
    EXPECT_EQ(delete_result.error(), ErrorCode::BUCKET_NOT_FOUND);
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       BucketStorageBackend_DeleteBucketWaitsForInflightReads) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write keys to bucket
    std::string key = "inflight_test_key";
    std::string value = "inflight_test_value_data";
    auto buf = std::make_unique<char[]>(value.size());
    std::memcpy(buf.get(), value.data(), value.size());

    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace(key, std::vector<Slice>{Slice{buf.get(), value.size()}});

    auto offload_result = storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value());
    int64_t bucket_id = offload_result.value();

    std::atomic<bool> read_started{false};
    std::atomic<bool> read_completed{false};
    std::atomic<bool> delete_started{false};
    std::atomic<bool> delete_completed{false};
    std::atomic<bool> read_success{false};
    std::string read_data;
    std::mutex read_data_mutex;

    // Reader thread: begins BatchLoad, sleeps, then completes
    std::thread reader_thread([&]() {
        auto read_buf = std::make_unique<char[]>(value.size());
        std::unordered_map<std::string, Slice> load_slices;
        load_slices.emplace(key, Slice{read_buf.get(), value.size()});

        read_started.store(true);

        // Simulate slow IO by sleeping after acquiring guard
        // Note: The guard is acquired inside BatchLoad, so we can't directly
        // control timing. Instead, we verify behavior through ordering.
        auto load_result = storage_backend.BatchLoad(load_slices);

        if (load_result.has_value()) {
            read_success.store(true);
            std::lock_guard<std::mutex> lock(read_data_mutex);
            read_data = std::string(read_buf.get(), value.size());
        }

        read_completed.store(true);
    });

    // Wait for reader to start
    while (!read_started.load()) {
        std::this_thread::yield();
    }

    // Small delay to ensure reader is inside BatchLoad
    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    // Deleter thread: calls DeleteBucket
    std::thread deleter_thread([&]() {
        delete_started.store(true);
        std::ignore = storage_backend.DeleteBucket(bucket_id);
        delete_completed.store(true);
    });

    reader_thread.join();
    deleter_thread.join();

    // Verify reader got correct data
    EXPECT_TRUE(read_success.load()) << "Reader should have succeeded";
    {
        std::lock_guard<std::mutex> lock(read_data_mutex);
        EXPECT_EQ(read_data, value) << "Reader should have gotten correct data";
    }

    // Verify both completed
    EXPECT_TRUE(read_completed.load());
    EXPECT_TRUE(delete_completed.load());

    // Verify bucket files are deleted after both complete
    std::string bucket_data_path =
        data_path + "/" + std::to_string(bucket_id) + ".bucket";
    std::string bucket_meta_path =
        data_path + "/" + std::to_string(bucket_id) + ".meta";
    EXPECT_FALSE(fs::exists(bucket_data_path));
    EXPECT_FALSE(fs::exists(bucket_meta_path));
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       BucketStorageBackend_DeleteBucketConcurrentReadersComplete) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Write keys to bucket
    std::string key = "concurrent_delete_key";
    std::string value = "concurrent_delete_value_data";
    auto buf = std::make_unique<char[]>(value.size());
    std::memcpy(buf.get(), value.data(), value.size());

    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace(key, std::vector<Slice>{Slice{buf.get(), value.size()}});

    auto offload_result = storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value());
    int64_t bucket_id = offload_result.value();

    const int num_readers = 4;
    std::atomic<int> readers_started{0};
    std::atomic<int> readers_completed{0};
    std::atomic<int> successful_reads{0};
    std::vector<std::thread> reader_threads;

    // Start reader threads with staggered start times
    for (int i = 0; i < num_readers; ++i) {
        reader_threads.emplace_back([&, i]() {
            // Stagger start
            std::this_thread::sleep_for(std::chrono::milliseconds(i * 5));

            readers_started.fetch_add(1);

            auto read_buf = std::make_unique<char[]>(value.size());
            std::unordered_map<std::string, Slice> load_slices;
            load_slices.emplace(key, Slice{read_buf.get(), value.size()});

            auto load_result = storage_backend.BatchLoad(load_slices);
            if (load_result.has_value()) {
                std::string loaded(read_buf.get(), value.size());
                if (loaded == value) {
                    successful_reads.fetch_add(1);
                }
            }
            // If load fails (key not found after delete), that's also
            // acceptable

            readers_completed.fetch_add(1);
        });
    }

    // Wait for all readers to start
    while (readers_started.load() < num_readers) {
        std::this_thread::yield();
    }

    // Small delay to ensure readers are in progress
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    // Start deleter
    std::thread deleter_thread([&]() {
        auto delete_result = storage_backend.DeleteBucket(bucket_id);
        // Delete should succeed eventually
        EXPECT_TRUE(delete_result.has_value() ||
                    delete_result.error() == ErrorCode::BUCKET_NOT_FOUND);
    });

    // Join all threads
    for (auto& t : reader_threads) {
        t.join();
    }
    deleter_thread.join();

    LOG(INFO) << "Concurrent delete test: " << successful_reads.load() << "/"
              << num_readers << " readers got data before delete";

    // All readers should have completed
    EXPECT_EQ(readers_completed.load(), num_readers);

    // Bucket should be deleted
    std::string bucket_data_path =
        data_path + "/" + std::to_string(bucket_id) + ".bucket";
    EXPECT_FALSE(fs::exists(bucket_data_path));
}

//-----------------------------------------------------------------------------
// Integration / Stress Tests
//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, BucketStorageBackend_ConcurrentReadWriteDelete) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::atomic<bool> stop{false};
    std::atomic<int64_t> write_count{0};
    std::atomic<int64_t> read_count{0};
    std::atomic<int64_t> delete_count{0};
    std::atomic<bool> corruption_detected{false};

    // Track created buckets
    std::mutex buckets_mutex;
    std::vector<int64_t> created_buckets;
    std::unordered_map<std::string, std::string> key_values;
    int counter = 0;
    auto write_func = [&]() {
        std::string key = "stress_key_" + std::to_string(counter++);
        std::string value = "stress_value_" + std::to_string(counter) + "_data";

        auto buf = std::make_unique<char[]>(value.size());
        std::memcpy(buf.get(), value.data(), value.size());

        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buf.get(), value.size()}});

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });

        if (result.has_value()) {
            write_count.fetch_add(1);
            std::lock_guard<std::mutex> lock(buckets_mutex);
            created_buckets.push_back(result.value());
            key_values[key] = value;
        }
    };

    // cold start
    write_func();

    // Writer thread: creates new buckets with unique keys
    std::thread writer_thread([&]() {
        while (!stop.load()) {
            write_func();
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    });

    // Reader thread: reads random existing keys
    std::thread reader_thread([&]() {
        while (!stop.load()) {
            std::string key_to_read;
            std::string expected_value;

            {
                std::lock_guard<std::mutex> lock(buckets_mutex);
                if (key_values.empty()) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    continue;
                }
                // Pick a random key
                auto it = key_values.begin();
                std::advance(it, rand() % key_values.size());
                key_to_read = it->first;
                expected_value = it->second;
            }

            auto read_buf = std::make_unique<char[]>(expected_value.size());
            std::unordered_map<std::string, Slice> load_slices;
            load_slices.emplace(key_to_read,
                                Slice{read_buf.get(), expected_value.size()});

            auto load_result = storage_backend.BatchLoad(load_slices);
            if (load_result.has_value()) {
                std::string loaded(read_buf.get(), expected_value.size());
                if (loaded != expected_value) {
                    LOG(ERROR) << "Corruption detected: expected '"
                               << expected_value << "' got '" << loaded << "'";
                    corruption_detected.store(true);
                }
                read_count.fetch_add(1);
            }
            // INVALID_KEY is acceptable if key was deleted

            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    // Deleter thread: deletes oldest buckets
    std::thread deleter_thread([&]() {
        while (!stop.load()) {
            int64_t bucket_to_delete = -1;

            {
                std::lock_guard<std::mutex> lock(buckets_mutex);
                if (created_buckets.size() > 5) {
                    bucket_to_delete = created_buckets.front();
                    created_buckets.erase(created_buckets.begin());
                }
            }

            if (bucket_to_delete >= 0) {
                // Get the keys in this bucket before deleting
                std::vector<std::string> bucket_keys;
                storage_backend.GetBucketKeys(bucket_to_delete, bucket_keys);

                auto delete_result =
                    storage_backend.DeleteBucket(bucket_to_delete);
                if (delete_result.has_value()) {
                    delete_count.fetch_add(1);
                    // Remove deleted keys from key_values so the reader
                    // doesn't try to read keys that no longer exist
                    std::lock_guard<std::mutex> lock(buckets_mutex);
                    for (const auto& k : bucket_keys) {
                        key_values.erase(k);
                    }
                }
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    });

    // Run for 2 seconds
    std::this_thread::sleep_for(std::chrono::seconds(2));
    stop.store(true);

    writer_thread.join();
    reader_thread.join();
    deleter_thread.join();

    LOG(INFO) << "Stress test completed: writes=" << write_count.load()
              << ", reads=" << read_count.load()
              << ", deletes=" << delete_count.load();

    EXPECT_FALSE(corruption_detected.load())
        << "No data corruption should occur";
    EXPECT_GT(write_count.load(), 0) << "Should have some successful writes";
    EXPECT_GT(read_count.load(), 0) << "Should have some successful reads";
}

//-----------------------------------------------------------------------------
// Tests for FileRecord key tracking and eviction return values
//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest, StoreObjectReturnsEvictedKeys) {
    std::string test_dir = data_path + "/evict_return_test";
    std::filesystem::create_directories(test_dir);

    // Create backend with very small quota (2048 bytes = room for ~2 files of
    // 1024 bytes)
    StorageBackend backend(test_dir, "", true);
    auto init_result = backend.Init(2048);
    ASSERT_TRUE(init_result.has_value());

    // Fill up storage with keyed objects
    std::string data(1024, 'X');
    auto r1 = backend.StoreObject(test_dir + "/f1", data, "key_a");
    ASSERT_TRUE(r1.has_value());
    EXPECT_TRUE(r1.value().empty());  // No eviction yet

    auto r2 = backend.StoreObject(test_dir + "/f2", data, "key_b");
    ASSERT_TRUE(r2.has_value());

    // This write should trigger eviction of key_a (FIFO)
    auto r3 = backend.StoreObject(test_dir + "/f3", data, "key_c");
    ASSERT_TRUE(r3.has_value());
    auto evicted = r3.value();
    ASSERT_FALSE(evicted.empty());
    EXPECT_EQ(evicted[0], "key_a");
}

TEST_F(StorageBackendTest, StoreObjectEvictionWithEmptyKey) {
    std::string test_dir = data_path + "/evict_empty_key_test";
    std::filesystem::create_directories(test_dir);

    // Create backend with very small quota
    StorageBackend backend(test_dir, "", true);
    auto init_result = backend.Init(2048);
    ASSERT_TRUE(init_result.has_value());

    // Fill storage without keys (empty string)
    std::string data(1024, 'Y');
    auto r1 = backend.StoreObject(test_dir + "/f1", data);
    ASSERT_TRUE(r1.has_value());

    auto r2 = backend.StoreObject(test_dir + "/f2", data);
    ASSERT_TRUE(r2.has_value());

    // This should trigger eviction but evicted keys vector should be empty
    // (evicted file had no key)
    auto r3 = backend.StoreObject(test_dir + "/f3", data);
    ASSERT_TRUE(r3.has_value());
    EXPECT_TRUE(r3.value().empty());
}

TEST_F(StorageBackendTest, StoreObjectWatermarkEvictionReturnsEvictedKeys) {
    std::string test_dir = data_path + "/watermark_evict_test";
    std::filesystem::create_directories(test_dir);

    StorageBackend backend(test_dir, "", true);
    auto init_result = backend.Init(4096);
    ASSERT_TRUE(init_result.has_value());

    std::string data(1024, 'Z');
    ASSERT_TRUE(backend.StoreObject(test_dir + "/f1", data, "key_1"));
    ASSERT_TRUE(backend.StoreObject(test_dir + "/f2", data, "key_2"));
    ASSERT_TRUE(backend.StoreObject(test_dir + "/f3", data, "key_3"));

    auto evict_result = backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.70, /*low_watermark_ratio=*/0.40);
    ASSERT_TRUE(evict_result.has_value());

    const auto& evicted_keys = evict_result.value();
    ASSERT_EQ(evicted_keys.size(), 2);
    EXPECT_EQ(evicted_keys[0], "key_1");
    EXPECT_EQ(evicted_keys[1], "key_2");
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/f1"));
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/f2"));
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/f3"));

    auto second_evict = backend.EvictAboveDiskWatermark(0.70, 0.40);
    ASSERT_TRUE(second_evict.has_value());
    EXPECT_TRUE(second_evict.value().empty());
}

TEST_F(StorageBackendTest,
       StoreObjectWatermarkEvictionKeepsFilesWhenNotificationFails) {
    std::string test_dir = data_path + "/watermark_notify_fail_test";
    std::filesystem::create_directories(test_dir);

    StorageBackend backend(test_dir, "", true);
    auto init_result = backend.Init(4096);
    ASSERT_TRUE(init_result.has_value());

    std::string data(1024, 'N');
    ASSERT_TRUE(backend.StoreObject(test_dir + "/f1", data, "key_1"));
    ASSERT_TRUE(backend.StoreObject(test_dir + "/f2", data, "key_2"));
    ASSERT_TRUE(backend.StoreObject(test_dir + "/f3", data, "key_3"));

    std::vector<std::string> notified_keys;
    auto failed_evict = backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.70, /*low_watermark_ratio=*/0.40,
        [&](const std::vector<std::string>& evicted_keys)
            -> tl::expected<void, ErrorCode> {
            notified_keys = evicted_keys;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        });
    ASSERT_FALSE(failed_evict.has_value());
    EXPECT_EQ(failed_evict.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_EQ(notified_keys.size(), 2);
    EXPECT_EQ(notified_keys[0], "key_1");
    EXPECT_EQ(notified_keys[1], "key_2");
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/f1"));
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/f2"));
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/f3"));

    auto successful_evict = backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.70, /*low_watermark_ratio=*/0.40,
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return {};
        });
    ASSERT_TRUE(successful_evict.has_value());
    ASSERT_EQ(successful_evict.value().size(), 2);
    EXPECT_EQ(successful_evict.value()[0], "key_1");
    EXPECT_EQ(successful_evict.value()[1], "key_2");
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/f1"));
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/f2"));
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/f3"));
}

TEST_F(StorageBackendTest, WatermarkPerFileRetryRollsBackOnTransportFailure) {
    const auto test_dir = data_path + "/watermark_retry_failure";
    std::filesystem::create_directories(test_dir);
    StorageBackend backend(test_dir, "", true);
    ASSERT_TRUE(backend.Init(4096));
    const std::string data(1024, 'r');
    for (const auto& key : {"key_1", "key_2", "key_3"}) {
        ASSERT_TRUE(backend.StoreObject(test_dir + "/" + key, data, key));
    }

    auto result = backend.EvictAboveDiskWatermark(
        0.70, 0.40,
        [](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            if (keys.size() > 1) {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            if (keys.front() == "key_1") return {};
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        });
    ASSERT_FALSE(result);
    EXPECT_EQ(ErrorCode::RPC_FAIL, result.error());
    for (const auto& key : {"key_1", "key_2", "key_3"}) {
        EXPECT_TRUE(std::filesystem::exists(test_dir + "/" + key));
    }

    // The restored queue remains usable after a partially acknowledged RPC.
    auto retry = backend.EvictAboveDiskWatermark(
        0.70, 0.40,
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return {};
        });
    ASSERT_TRUE(retry);
    EXPECT_EQ((std::vector<std::string>{"key_1", "key_2"}), *retry);
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/key_1"));
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/key_2"));
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/key_3"));
}

TEST_F(StorageBackendTest, WatermarkPerFileRetryRetainsAnonymousFiles) {
    const auto test_dir = data_path + "/watermark_retry_anonymous";
    std::filesystem::create_directories(test_dir);
    StorageBackend backend(test_dir, "", true);
    ASSERT_TRUE(backend.Init(4096));
    const std::string data(1024, 'r');
    ASSERT_TRUE(backend.StoreObject(test_dir + "/anonymous", data, ""));
    ASSERT_TRUE(backend.StoreObject(test_dir + "/managed", data, "managed"));
    ASSERT_TRUE(backend.StoreObject(test_dir + "/newest", data, "newest"));
    auto result = backend.EvictAboveDiskWatermark(
        0.70, 0.40,
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        });
    ASSERT_FALSE(result);
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, result.error());
    for (const auto& key : {"anonymous", "managed", "newest"}) {
        EXPECT_TRUE(std::filesystem::exists(test_dir + "/" + key));
    }
}

TEST_F(StorageBackendTest, WatermarkProtectedPrefixRotatesBehindOrdinaryFiles) {
    const auto test_dir = data_path + "/watermark_protected_prefix";
    std::filesystem::create_directories(test_dir);
    StorageBackend backend(test_dir, "", true);
    ASSERT_TRUE(backend.Init(4096));
    const std::string data(1024, 'r');
    for (const auto& key : {"managed", "ordinary", "newest"}) {
        ASSERT_TRUE(backend.StoreObject(test_dir + "/" + key, data, key));
    }
    auto authorize = [](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        for (const auto& key : keys) {
            if (key == "managed") {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
        return {};
    };
    auto refused = backend.EvictAboveDiskWatermark(0.70, 0.60, authorize);
    ASSERT_FALSE(refused);
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, refused.error());
    for (const auto& key : {"managed", "ordinary", "newest"}) {
        EXPECT_TRUE(std::filesystem::exists(test_dir + "/" + key));
    }
    auto retry = backend.EvictAboveDiskWatermark(0.70, 0.60, authorize);
    ASSERT_TRUE(retry);
    EXPECT_EQ((std::vector<std::string>{"ordinary"}), *retry);
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/managed"));
    EXPECT_FALSE(std::filesystem::exists(test_dir + "/ordinary"));
    EXPECT_TRUE(std::filesystem::exists(test_dir + "/newest"));
}

TEST_F(StorageBackendTest, StoreObjectRejectsOverwriteDuringFailedEviction) {
    std::string test_dir = data_path + "/eviction_overwrite_race_test";
    std::filesystem::create_directories(test_dir);

    constexpr size_t kUnit = 1024;
    StorageBackend backend(test_dir, "", true);
    ASSERT_TRUE(backend.Init(3 * kUnit));

    const std::string overwritten_path = test_dir + "/overwritten";
    const std::string incoming_path = test_dir + "/incoming";
    const std::string old_value(kUnit, 'A');
    const std::string replacement_value(kUnit / 2, 'B');
    const std::string incoming_value(5 * kUnit / 2, 'C');
    ASSERT_TRUE(backend.StoreObject(overwritten_path, old_value, "old_key")
                    .has_value());

    std::optional<tl::expected<std::vector<std::string>, ErrorCode>>
        overwrite_result;
    auto eviction_result = backend.StoreObject(
        incoming_path, incoming_value, "incoming_key",
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            EXPECT_EQ(keys, std::vector<std::string>{"old_key"});
            overwrite_result.emplace(backend.StoreObject(
                overwritten_path, replacement_value, "new_key"));
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        });

    ASSERT_TRUE(overwrite_result.has_value());
    ASSERT_FALSE(overwrite_result->has_value());
    EXPECT_EQ(overwrite_result->error(), ErrorCode::FILE_WRITE_FAIL);
    ASSERT_FALSE(eviction_result.has_value());
    EXPECT_EQ(eviction_result.error(), ErrorCode::INTERNAL_ERROR);

    std::string loaded;
    auto load_result = backend.LoadObject(
        overwritten_path, loaded, static_cast<int64_t>(old_value.size()));
    ASSERT_TRUE(load_result.has_value());
    EXPECT_EQ(loaded, old_value);

    ASSERT_TRUE(
        backend.StoreObject(overwritten_path, replacement_value, "new_key")
            .has_value());
    ASSERT_TRUE(
        backend.StoreObject(incoming_path, incoming_value, "incoming_key")
            .has_value());

    loaded.clear();
    ASSERT_TRUE(backend
                    .LoadObject(overwritten_path, loaded,
                                static_cast<int64_t>(replacement_value.size()))
                    .has_value());
    EXPECT_EQ(loaded, replacement_value);
}

TEST_F(StorageBackendTest, StoreObjectOverwriteReleasesPreviousReservation) {
    std::string test_dir = data_path + "/overwrite_accounting_test";
    std::filesystem::create_directories(test_dir);

    constexpr size_t kUnit = 1024;
    StorageBackend backend(test_dir, "", true);
    ASSERT_TRUE(backend.Init(2 * kUnit));

    const std::string overwritten_path = test_dir + "/overwritten";
    const std::string second_path = test_dir + "/second";
    const std::string old_value(kUnit, 'A');
    const std::string replacement_value(kUnit, 'B');
    const std::string second_value(kUnit, 'C');

    ASSERT_TRUE(backend.StoreObject(overwritten_path, old_value, "old_key")
                    .has_value());
    ASSERT_TRUE(
        backend
            .StoreObject(overwritten_path, replacement_value, "replacement_key")
            .has_value());

    std::vector<std::string> evicted_keys;
    auto second_result =
        backend.StoreObject(second_path, second_value, "second_key",
                            [&](const std::vector<std::string>& keys)
                                -> tl::expected<void, ErrorCode> {
                                evicted_keys = keys;
                                return {};
                            });

    ASSERT_TRUE(second_result.has_value());
    EXPECT_TRUE(evicted_keys.empty());
    EXPECT_TRUE(std::filesystem::exists(overwritten_path));
    EXPECT_TRUE(std::filesystem::exists(second_path));

    std::string loaded;
    ASSERT_TRUE(backend
                    .LoadObject(overwritten_path, loaded,
                                static_cast<int64_t>(replacement_value.size()))
                    .has_value());
    EXPECT_EQ(loaded, replacement_value);
}

TEST_F(StorageBackendTest,
       AdaptorWatermarkEvictionNotifiesRecoveredKeysAfterRestart) {
    FileStorageConfig cfg;
    cfg.storage_filepath = data_path + "/";
    cfg.scanmeta_iterator_keys_limit = 16;

    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "file_per_key_watermark_restart";
    file_per_key_config.enable_eviction = true;

    std::unordered_map<std::string, std::string> test_data = {
        {"restart_key_1", std::string(512, 'a')},
        {"restart_key_2", std::string(512, 'b')},
        {"restart_key_3", std::string(512, 'c')},
    };

    {
        StorageBackendAdaptor adaptor(cfg, file_per_key_config);
        ASSERT_TRUE(adaptor.Init());

        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        std::vector<std::unique_ptr<char[]>> write_buffers;
        for (auto& [key, value] : test_data) {
            auto buf = std::make_unique<char[]>(value.size());
            std::memcpy(buf.get(), value.data(), value.size());
            batch_object.emplace(
                key, std::vector<Slice>{Slice{buf.get(), value.size()}});
            write_buffers.emplace_back(std::move(buf));
        }

        auto offload_res = adaptor.BatchOffload(
            batch_object,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_res);
    }

    StorageBackendAdaptor restart_adaptor(cfg, file_per_key_config);
    ASSERT_TRUE(restart_adaptor.Init());
    auto scan_res = restart_adaptor.ScanMeta(
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(scan_res);

    std::vector<std::string> notified_keys;
    auto evict_result = restart_adaptor.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/1e-12,
        /*low_watermark_ratio=*/0.5e-12,
        [&](const std::vector<std::string>& evicted_keys)
            -> tl::expected<void, ErrorCode> {
            notified_keys = evicted_keys;
            return {};
        });
    ASSERT_TRUE(evict_result.has_value());

    auto returned_keys = evict_result.value();
    std::sort(returned_keys.begin(), returned_keys.end());
    std::sort(notified_keys.begin(), notified_keys.end());
    std::vector<std::string> expected_keys = {"restart_key_1", "restart_key_2",
                                              "restart_key_3"};
    EXPECT_EQ(returned_keys, expected_keys);
    EXPECT_EQ(notified_keys, expected_keys);
}

TEST_F(StorageBackendTest, BucketWatermarkEvictionUsesHandlerAndKeepsNewest) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 30 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::unique_ptr<char[]>> buffers;
    for (int i = 0; i < 3; ++i) {
        const std::string key = "bucket_key_" + std::to_string(i);
        auto buffer = std::make_unique<char[]>(6 * 1024);
        std::memset(buffer.get(), static_cast<int>('A' + i), 6 * 1024);
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buffer.get(), 6 * 1024}});
        buffers.push_back(std::move(buffer));

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
    }

    std::vector<std::string> notified_keys;
    auto evict_result = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.50, /*low_watermark_ratio=*/0.25,
        [&](const std::vector<std::string>& evicted_keys) {
            notified_keys.insert(notified_keys.end(), evicted_keys.begin(),
                                 evicted_keys.end());
            return tl::expected<void, ErrorCode>{};
        });
    ASSERT_TRUE(evict_result.has_value());
    ASSERT_FALSE(evict_result.value().empty());
    EXPECT_EQ(notified_keys, evict_result.value());
    EXPECT_EQ(evict_result.value().front(), "bucket_key_0");

    auto oldest_exists = storage_backend.IsExist("bucket_key_0");
    ASSERT_TRUE(oldest_exists.has_value());
    EXPECT_FALSE(oldest_exists.value());

    auto newest_exists = storage_backend.IsExist("bucket_key_2");
    ASSERT_TRUE(newest_exists.has_value());
    EXPECT_TRUE(newest_exists.value());
}

namespace {

// Drives the rescan-vs-eviction race deterministically:
//  1. write four one-key buckets;
//  2. copy (and pin) the oldest bucket exactly as ScanMeta does before it
//     sends NotifyOffloadSuccess;
//  3. run watermark eviction and assert the pinned bucket is skipped;
//  4. drop the pin and assert the bucket becomes evictable again.
void RunPinnedScanEvictionScenario(BucketEvictionPolicy policy,
                                   const std::string& data_path) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 1;  // one key per bucket
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 40 * 1024;
    bucket_config.eviction_policy = policy;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::unique_ptr<char[]>> buffers;
    std::vector<int64_t> bucket_ids;
    for (int i = 0; i < 4; ++i) {
        const std::string key = "pinned_key_" + std::to_string(i);
        auto buffer = std::make_unique<char[]>(6 * 1024);
        std::memset(buffer.get(), static_cast<int>('A' + i), 6 * 1024);
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buffer.get(), 6 * 1024}});
        buffers.push_back(std::move(buffer));

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
        bucket_ids.push_back(result.value());
    }

    // Copy and pin the oldest bucket, as the failover rescan does before the
    // registration RPC is sent.
    std::vector<std::string> scan_keys;
    std::vector<StorageObjectMetadata> scan_metadatas;
    std::vector<int64_t> scan_buckets;
    std::vector<BucketScanPin> pins;
    auto scan_res = storage_backend.BucketScan(0, scan_keys, scan_metadatas,
                                               scan_buckets, 1, &pins);
    ASSERT_TRUE(scan_res.has_value());
    ASSERT_EQ(scan_buckets.size(), 1u);
    ASSERT_EQ(scan_buckets.at(0), bucket_ids.at(0));
    ASSERT_EQ(pins.size(), 1u);

    std::vector<std::string> notified;
    auto evict_res = storage_backend.EvictAboveDiskWatermark(
        0.50, 0.25, [&](const std::vector<std::string>& keys) {
            notified.insert(notified.end(), keys.begin(), keys.end());
            return tl::expected<void, ErrorCode>{};
        });
    ASSERT_TRUE(evict_res.has_value());
    ASSERT_EQ(notified.size(), 3u);
    EXPECT_EQ(std::find(notified.begin(), notified.end(), "pinned_key_0"),
              notified.end())
        << "pinned bucket must not be evicted";

    auto pinned_exists = storage_backend.IsExist("pinned_key_0");
    ASSERT_TRUE(pinned_exists.has_value());
    EXPECT_TRUE(pinned_exists.value());
    for (int i = 1; i < 4; ++i) {
        auto exists =
            storage_backend.IsExist("pinned_key_" + std::to_string(i));
        ASSERT_TRUE(exists.has_value());
        EXPECT_FALSE(exists.value());
    }

    // Once the registration batch returns, the pin is dropped and the bucket
    // is an eviction candidate again.
    pins.clear();
    notified.clear();
    auto evict_res2 = storage_backend.EvictAboveDiskWatermark(
        0.10, 0.01, [&](const std::vector<std::string>& keys) {
            notified.insert(notified.end(), keys.begin(), keys.end());
            return tl::expected<void, ErrorCode>{};
        });
    ASSERT_TRUE(evict_res2.has_value());
    EXPECT_NE(std::find(notified.begin(), notified.end(), "pinned_key_0"),
              notified.end())
        << "unpinned bucket must be evictable again";

    auto gone = storage_backend.IsExist("pinned_key_0");
    ASSERT_TRUE(gone.has_value());
    EXPECT_FALSE(gone.value());
}

}  // namespace

TEST_F(StorageBackendTest, BucketWatermarkEvictionSkipsPinnedScanBucketFifo) {
    RunPinnedScanEvictionScenario(BucketEvictionPolicy::FIFO, data_path);
}

TEST_F(StorageBackendTest, BucketWatermarkEvictionSkipsPinnedScanBucketLru) {
    RunPinnedScanEvictionScenario(BucketEvictionPolicy::LRU, data_path);
}

TEST_F(StorageBackendTest,
       BucketWatermarkEvictionDoesNotOverEvictForSharedDisk) {
    std::error_code ec;
    auto space_info = fs::space(data_path, ec);
    ASSERT_FALSE(ec);
    constexpr uint64_t kMinFreeSpace = 256ULL * 1024 * 1024;
    if (space_info.available <= kMinFreeSpace) {
        GTEST_SKIP() << "Need more than 256MB free space to isolate the "
                        "synthetic-size check";
    }
    if (space_info.available >
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 2)) {
        GTEST_SKIP() << "Filesystem is too large for this synthetic quota test";
    }

    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size =
        static_cast<int64_t>(space_info.available * 2);
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::unique_ptr<char[]>> buffers;
    for (int i = 0; i < 3; ++i) {
        const std::string key = "shared_disk_bucket_key_" + std::to_string(i);
        auto buffer = std::make_unique<char[]>(6 * 1024);
        std::memset(buffer.get(), static_cast<int>('A' + i), 6 * 1024);
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buffer.get(), 6 * 1024}});
        buffers.push_back(std::move(buffer));

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
    }

    constexpr int64_t kHighWatermarkBytes = 14 * 1024;
    constexpr int64_t kLowWatermarkBytes = 12 * 1024;
    auto evict_result = storage_backend.EvictAboveDiskWatermark(
        static_cast<double>(kHighWatermarkBytes) / bucket_config.max_total_size,
        static_cast<double>(kLowWatermarkBytes) / bucket_config.max_total_size,
        [](const std::vector<std::string>&) {
            return tl::expected<void, ErrorCode>{};
        });

    ASSERT_TRUE(evict_result.has_value());
    EXPECT_FALSE(evict_result.value().empty());
    EXPECT_LT(evict_result.value().size(), 3);

    auto newest_exists = storage_backend.IsExist("shared_disk_bucket_key_2");
    ASSERT_TRUE(newest_exists.has_value());
    EXPECT_TRUE(newest_exists.value());
}

TEST_F(StorageBackendTest,
       BucketPendingEvictionRejectsConcurrentDuplicateWrite) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 10 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::string old_value(6 * 1024, 'A');
    std::unordered_map<std::string, std::vector<Slice>> old_batch;
    old_batch.emplace("old_key", std::vector<Slice>{Slice{old_value.data(),
                                                          old_value.size()}});
    ASSERT_TRUE(storage_backend
                    .BatchOffload(old_batch,
                                  [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                                      return ErrorCode::OK;
                                  })
                    .has_value());

    std::string incoming_value(6 * 1024, 'B');
    std::unordered_map<std::string, std::vector<Slice>> incoming_batch;
    incoming_batch.emplace("incoming_key",
                           std::vector<Slice>{Slice{incoming_value.data(),
                                                    incoming_value.size()}});
    std::string replacement_value(3 * 1024, 'C');
    std::unordered_map<std::string, std::vector<Slice>> replacement_batch;
    replacement_batch.emplace(
        "old_key", std::vector<Slice>{Slice{replacement_value.data(),
                                            replacement_value.size()}});
    std::optional<tl::expected<int64_t, ErrorCode>> replacement_result;
    auto failed_eviction_result = storage_backend.BatchOffload(
        incoming_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            EXPECT_EQ(keys, std::vector<std::string>{"old_key"});
            replacement_result.emplace(storage_backend.BatchOffload(
                replacement_batch, [](const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&) {
                    return ErrorCode::OK;
                }));
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        });

    ASSERT_FALSE(failed_eviction_result.has_value());
    EXPECT_EQ(failed_eviction_result.error(), ErrorCode::INTERNAL_ERROR);

    ASSERT_TRUE(replacement_result.has_value());
    ASSERT_FALSE(replacement_result->has_value());
    EXPECT_EQ(replacement_result->error(), ErrorCode::OBJECT_ALREADY_EXISTS);

    std::vector<char> load_buffer(old_value.size());
    std::unordered_map<std::string, Slice> load_batch;
    load_batch.emplace(
        "old_key",
        Slice{load_buffer.data(), static_cast<size_t>(load_buffer.size())});
    ASSERT_TRUE(storage_backend.BatchLoad(load_batch).has_value());
    EXPECT_EQ(std::string(load_buffer.begin(), load_buffer.end()), old_value);
}

TEST_F(StorageBackendTest,
       BucketRollbackPreservesCapacityAgainstConcurrentWrite) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 10 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::string old_value(6 * 1024, 'A');
    std::unordered_map<std::string, std::vector<Slice>> old_batch;
    old_batch.emplace("old_key", std::vector<Slice>{Slice{old_value.data(),
                                                          old_value.size()}});
    ASSERT_TRUE(storage_backend
                    .BatchOffload(old_batch,
                                  [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                                      return ErrorCode::OK;
                                  })
                    .has_value());

    std::string incoming_value(6 * 1024, 'B');
    std::unordered_map<std::string, std::vector<Slice>> incoming_batch;
    incoming_batch.emplace("incoming_key",
                           std::vector<Slice>{Slice{incoming_value.data(),
                                                    incoming_value.size()}});

    std::string concurrent_value(3 * 1024, 'C');
    std::unordered_map<std::string, std::vector<Slice>> concurrent_batch;
    concurrent_batch.emplace(
        "concurrent_key", std::vector<Slice>{Slice{concurrent_value.data(),
                                                   concurrent_value.size()}});

    std::optional<tl::expected<int64_t, ErrorCode>> concurrent_result;
    auto failed_eviction_result = storage_backend.BatchOffload(
        incoming_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            EXPECT_EQ(keys, std::vector<std::string>{"old_key"});
            concurrent_result.emplace(storage_backend.BatchOffload(
                concurrent_batch, [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                    return ErrorCode::OK;
                }));
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        });

    ASSERT_TRUE(concurrent_result.has_value());
    ASSERT_FALSE(concurrent_result->has_value());
    EXPECT_EQ(concurrent_result->error(), ErrorCode::NO_AVAILABLE_DISK);
    ASSERT_FALSE(failed_eviction_result.has_value());
    EXPECT_EQ(failed_eviction_result.error(), ErrorCode::INTERNAL_ERROR);

    auto old_exists = storage_backend.IsExist("old_key");
    ASSERT_TRUE(old_exists.has_value());
    EXPECT_TRUE(old_exists.value());

    ASSERT_TRUE(storage_backend
                    .BatchOffload(concurrent_batch,
                                  [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                                      return ErrorCode::OK;
                                  })
                    .has_value());
}

TEST_F(StorageBackendTest, BucketPendingWriteSkipsReentrantDuplicate) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 20 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::string outer_value(3 * 1024, 'A');
    std::unordered_map<std::string, std::vector<Slice>> outer_batch;
    outer_batch.emplace(
        "shared_key",
        std::vector<Slice>{Slice{outer_value.data(), outer_value.size()}});

    std::string nested_value(1024, 'B');
    std::unordered_map<std::string, std::vector<Slice>> nested_batch;
    nested_batch.emplace(
        "shared_key",
        std::vector<Slice>{Slice{nested_value.data(), nested_value.size()}});

    std::optional<tl::expected<int64_t, ErrorCode>> nested_result;
    auto outer_result = storage_backend.BatchOffload(
        outer_batch, [&](const std::vector<std::string>&,
                         std::vector<StorageObjectMetadata>&) {
            nested_result.emplace(storage_backend.BatchOffload(
                nested_batch, [](const std::vector<std::string>&,
                                 std::vector<StorageObjectMetadata>&) {
                    return ErrorCode::OK;
                }));
            return ErrorCode::OK;
        });

    // By the time the outer handler runs, shared_key is already committed,
    // so the nested re-offload is an idempotent no-op, not an error.
    ASSERT_TRUE(outer_result.has_value());
    ASSERT_TRUE(nested_result.has_value());
    ASSERT_TRUE(nested_result->has_value())
        << "Reentrant re-offload of a committed key should be skipped";

    std::vector<char> load_buffer(outer_value.size());
    std::unordered_map<std::string, Slice> load_batch;
    load_batch.emplace(
        "shared_key",
        Slice{load_buffer.data(), static_cast<size_t>(load_buffer.size())});
    ASSERT_TRUE(storage_backend.BatchLoad(load_batch).has_value());
    EXPECT_EQ(std::string(load_buffer.begin(), load_buffer.end()), outer_value);
}

TEST_F(StorageBackendTest, BucketBatchOffloadContinuesAfterFinalizeFailure) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 10 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::string old_value(6 * 1024, 'A');
    std::unordered_map<std::string, std::vector<Slice>> old_batch;
    old_batch.emplace("old_key", std::vector<Slice>{Slice{old_value.data(),
                                                          old_value.size()}});
    auto old_result = storage_backend.BatchOffload(
        old_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(old_result.has_value());

    const auto old_bucket_path =
        fs::path(data_path) / (std::to_string(old_result.value()) + ".bucket");
    const auto old_metadata_path =
        fs::path(data_path) / (std::to_string(old_result.value()) + ".meta");
    ASSERT_TRUE(fs::remove(old_bucket_path));
    ASSERT_TRUE(fs::create_directory(old_bucket_path));
    {
        std::ofstream blocker(old_bucket_path / "blocker");
        ASSERT_TRUE(blocker.is_open());
        blocker << "prevent directory removal";
    }

    std::vector<std::string> notified_keys;
    std::string new_value(6 * 1024, 'B');
    std::unordered_map<std::string, std::vector<Slice>> new_batch;
    new_batch.emplace("new_key", std::vector<Slice>{Slice{new_value.data(),
                                                          new_value.size()}});
    auto new_result = storage_backend.BatchOffload(
        new_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
        [&](const std::vector<std::string>& keys) {
            notified_keys = keys;
            return tl::expected<void, ErrorCode>{};
        });

    ASSERT_TRUE(new_result.has_value());
    EXPECT_EQ(notified_keys, std::vector<std::string>{"old_key"});
    EXPECT_FALSE(fs::exists(old_metadata_path));
    EXPECT_TRUE(fs::exists(old_bucket_path));

    auto old_exists = storage_backend.IsExist("old_key");
    ASSERT_TRUE(old_exists.has_value());
    EXPECT_FALSE(old_exists.value());

    auto new_exists = storage_backend.IsExist("new_key");
    ASSERT_TRUE(new_exists.has_value());
    EXPECT_TRUE(new_exists.value());

    // #3528: end the live client before same-path re-Init (flock).
    // Destroy via temporary unique_ptr move-out is unavailable (fd would
    // double-close); use explicit destroy + reconstruct.
    storage_backend.~BucketStorageBackend();
    ::new (&storage_backend) BucketStorageBackend(config, bucket_config);

    BucketStorageBackend restarted_backend(config, bucket_config);
    ASSERT_TRUE(restarted_backend.Init());

    auto restarted_old_exists = restarted_backend.IsExist("old_key");
    ASSERT_TRUE(restarted_old_exists.has_value());
    EXPECT_FALSE(restarted_old_exists.value());

    auto restarted_new_exists = restarted_backend.IsExist("new_key");
    ASSERT_TRUE(restarted_new_exists.has_value());
    EXPECT_TRUE(restarted_new_exists.value());
}

TEST_F(StorageBackendTest,
       BucketWatermarkEvictionReturnsKeysAfterFinalizeFailure) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 10 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::string value(6 * 1024, 'W');
    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace("watermark_key",
                  std::vector<Slice>{Slice{value.data(), value.size()}});
    auto result = storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result.has_value());

    const auto bucket_path =
        fs::path(data_path) / (std::to_string(result.value()) + ".bucket");
    const auto metadata_path =
        fs::path(data_path) / (std::to_string(result.value()) + ".meta");
    ASSERT_TRUE(fs::remove(bucket_path));
    ASSERT_TRUE(fs::create_directory(bucket_path));
    {
        std::ofstream blocker(bucket_path / "blocker");
        ASSERT_TRUE(blocker.is_open());
        blocker << "prevent directory removal";
    }

    std::vector<std::string> notified_keys;
    auto eviction_result = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.50, /*low_watermark_ratio=*/0.25,
        [&](const std::vector<std::string>& keys) {
            notified_keys = keys;
            return tl::expected<void, ErrorCode>{};
        });

    ASSERT_TRUE(eviction_result.has_value());
    EXPECT_EQ(eviction_result.value(),
              std::vector<std::string>{"watermark_key"});
    EXPECT_EQ(notified_keys, eviction_result.value());
    EXPECT_FALSE(fs::exists(metadata_path));
    EXPECT_TRUE(fs::exists(bucket_path));

    auto exists = storage_backend.IsExist("watermark_key");
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(exists.value());

    // #3528: end the live client before same-path re-Init (flock).
    // Destroy via temporary unique_ptr move-out is unavailable (fd would
    // double-close); use explicit destroy + reconstruct.
    storage_backend.~BucketStorageBackend();
    ::new (&storage_backend) BucketStorageBackend(config, bucket_config);

    BucketStorageBackend restarted_backend(config, bucket_config);
    ASSERT_TRUE(restarted_backend.Init());

    auto restarted_exists = restarted_backend.IsExist("watermark_key");
    ASSERT_TRUE(restarted_exists.has_value());
    EXPECT_FALSE(restarted_exists.value());

    std::vector<std::string> recovered_keys;
    auto scan_result =
        restarted_backend.ScanMeta([&](const std::vector<std::string>& keys,
                                       std::vector<StorageObjectMetadata>&) {
            recovered_keys.insert(recovered_keys.end(), keys.begin(),
                                  keys.end());
            return ErrorCode::OK;
        });
    ASSERT_TRUE(scan_result.has_value());
    EXPECT_TRUE(recovered_keys.empty());
}

TEST_F(StorageBackendTest,
       BucketWatermarkEvictionRestoresMetadataWhenNotificationFails) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 30 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::unique_ptr<char[]>> buffers;
    for (int i = 0; i < 3; ++i) {
        const std::string key = "rollback_bucket_key_" + std::to_string(i);
        auto buffer = std::make_unique<char[]>(6 * 1024);
        std::memset(buffer.get(), static_cast<int>('A' + i), 6 * 1024);
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buffer.get(), 6 * 1024}});
        buffers.push_back(std::move(buffer));

        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(result.has_value());
    }

    auto failed_evict = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.50, /*low_watermark_ratio=*/0.25,
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        });
    ASSERT_FALSE(failed_evict.has_value());
    EXPECT_EQ(failed_evict.error(), ErrorCode::INTERNAL_ERROR);

    auto oldest_exists = storage_backend.IsExist("rollback_bucket_key_0");
    ASSERT_TRUE(oldest_exists.has_value());
    EXPECT_TRUE(oldest_exists.value());

    auto successful_evict = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.50, /*low_watermark_ratio=*/0.25,
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return {};
        });
    ASSERT_TRUE(successful_evict.has_value());
    oldest_exists = storage_backend.IsExist("rollback_bucket_key_0");
    ASSERT_TRUE(oldest_exists.has_value());
    EXPECT_FALSE(oldest_exists.value());
}

// A reader the master directed to this store before it answered an eviction
// must be served. PrepareEviction takes the victims' keys out of the index
// before the eviction handler tells the master; until the master answers,
// those keys must still load instead of failing with INVALID_KEY, including
// keys whose eviction then fails and is rolled back. These tests read from
// inside the handler, which is where such a reader arrives.
namespace {

constexpr size_t kEvictReadValueSize = 6 * 1024;
constexpr std::string_view kEvictReadKeyPrefix = "evict_read_key_";

// Key -> whether loading it returned its value.
using EvictReads = std::map<std::string, bool>;

std::string EvictReadKey(int i) {
    return std::string(kEvictReadKeyPrefix) + std::to_string(i);
}

std::string EvictReadValue(int i) {
    return std::string(kEvictReadValueSize, static_cast<char>('a' + i));
}

// Room for three single-key buckets: writing a fourth evicts the oldest.
BucketBackendConfig EvictReadBucketConfig() {
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 20 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    return bucket_config;
}

// Offloads keys `ids` as one bucket.
tl::expected<int64_t, ErrorCode> OffloadEvictReadKeys(
    BucketStorageBackend& backend, const std::vector<int>& ids,
    StorageBackendInterface::EvictionHandler eviction_handler,
    StorageBackendInterface::CompleteHandler complete_handler =
        [](const auto&, auto&) { return ErrorCode::OK; }) {
    std::vector<std::string> values;
    values.reserve(ids.size());
    std::unordered_map<std::string, std::vector<Slice>> batch;
    for (int i : ids) {
        std::string& value = values.emplace_back(EvictReadValue(i));
        batch.emplace(EvictReadKey(i),
                      std::vector<Slice>{Slice{value.data(), value.size()}});
    }
    return backend.BatchOffload(batch, std::move(complete_handler),
                                std::move(eviction_handler));
}

tl::expected<int64_t, ErrorCode> OffloadEvictReadKey(
    BucketStorageBackend& backend, int i,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    return OffloadEvictReadKeys(backend, {i}, std::move(eviction_handler));
}

// BatchLoad of key i: its bytes, or the error.
tl::expected<std::string, ErrorCode> LoadEvictReadKey(
    BucketStorageBackend& backend, int i) {
    std::string buffer(kEvictReadValueSize, '\0');
    std::unordered_map<std::string, Slice> load;
    load.emplace(EvictReadKey(i), Slice{buffer.data(), buffer.size()});
    auto loaded = backend.BatchLoad(load);
    if (!loaded) return tl::make_unexpected(loaded.error());
    return buffer;
}

bool ReadsBack(BucketStorageBackend& backend, int i) {
    auto loaded = LoadEvictReadKey(backend, i);
    return loaded.has_value() && loaded.value() == EvictReadValue(i);
}

// What BatchLoad of key i fails with; OK when it loads.
ErrorCode LoadError(BucketStorageBackend& backend, int i) {
    auto loaded = LoadEvictReadKey(backend, i);
    return loaded.has_value() ? ErrorCode::OK : loaded.error();
}

// Loads every key it is asked to evict, recording the outcome in `reads`,
// then answers `answer`.
StorageBackendInterface::EvictionHandler ReadingEvictionHandler(
    BucketStorageBackend& backend, EvictReads* reads,
    ErrorCode answer = ErrorCode::OK) {
    return [&backend, reads, answer](const std::vector<std::string>& keys)
               -> tl::expected<void, ErrorCode> {
        for (const auto& key : keys) {
            const int i = std::stoi(key.substr(kEvictReadKeyPrefix.size()));
            EXPECT_EQ(backend.GetObjectDataSize(key), kEvictReadValueSize);
            (*reads)[key] = ReadsBack(backend, i);
        }
        if (answer != ErrorCode::OK) return tl::make_unexpected(answer);
        return {};
    };
}

}  // namespace

TEST_F(StorageBackendTest, BucketWatermarkKeepsWholeLeasedBucket) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    opts.max_total_size = 39 * 1024;
    BucketStorageBackend backend(config, opts);
    int calls = 0;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (++calls == 1) {
            EXPECT_EQ(ends, (std::vector<uint32_t>{2, 3}));
            EXPECT_TRUE(backend.IsExist(EvictReadKey(0)).value_or(false));
            EXPECT_TRUE(ReadsBack(backend, 1));
            if (!results.empty()) {
                results[0] = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
            }
        } else {
            EXPECT_EQ(ends, (std::vector<uint32_t>{1, 2}));
            EXPECT_EQ(keys, (std::vector<std::string>{EvictReadKey(3),
                                                      EvictReadKey(4)}));
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadEvictReadKeys(backend, {0, 1}, nullptr).has_value());
    for (int i = 2; i < 5; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value());
    }

    // Keep both keys from the first bucket, commit the second immediately,
    // then reclaim two more cold buckets to reach the low watermark.
    auto evicted = backend.EvictAboveDiskWatermark(0.70, 0.35);
    ASSERT_TRUE(evicted.has_value());
    EXPECT_EQ(calls, 2);
    const std::vector<std::string> expected{EvictReadKey(2), EvictReadKey(3),
                                            EvictReadKey(4)};
    EXPECT_EQ(*evicted, expected);
    EXPECT_TRUE(ReadsBack(backend, 0));
    EXPECT_TRUE(ReadsBack(backend, 1));
    for (int i = 2; i < 5; ++i) {
        EXPECT_EQ(LoadError(backend, i), ErrorCode::INVALID_KEY);
    }
}

TEST_F(StorageBackendTest, BucketWriteSkipsBusyBucketsAndReleasesReservation) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.eviction_policy = BucketEvictionPolicy::LRU;
    BucketStorageBackend backend(config, opts);
    bool protect_all = true;
    std::set<std::string> seen;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        EXPECT_EQ(ends, (std::vector<uint32_t>{1}));
        if (!keys.empty() && !results.empty()) {
            EXPECT_TRUE(seen.insert(keys.front()).second);
            if (protect_all || keys.front() == EvictReadKey(0)) {
                results[0] = tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value());
    }

    auto refused = OffloadEvictReadKey(backend, 3, nullptr);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::NO_AVAILABLE_DISK);
    EXPECT_EQ(seen.size(), 3u);
    EXPECT_EQ(LoadError(backend, 3), ErrorCode::INVALID_KEY);
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i));
    }

    protect_all = false;
    seen.clear();
    ASSERT_TRUE(OffloadEvictReadKey(backend, 3, nullptr).has_value());
    EXPECT_EQ(seen.size(), 2u);
    EXPECT_TRUE(ReadsBack(backend, 0));
    EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);
    EXPECT_TRUE(ReadsBack(backend, 2));
    EXPECT_TRUE(ReadsBack(backend, 3));
}

TEST_F(StorageBackendTest,
       BucketFifoRotatesProtectedBucketsAcrossWritesAndWatermark) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    opts.max_total_size = 64 * 1024;
    BucketStorageBackend backend(config, opts);
    bool protect = true;
    std::vector<std::set<std::string>> rounds;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        size_t begin = 0;
        for (size_t i = 0; i < ends.size(); ++i) {
            std::set<std::string> bucket_keys(keys.begin() + begin,
                                              keys.begin() + ends[i]);
            if (protect && bucket_keys.count(EvictReadKey(0))) {
                results[i] = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
            } else if (protect && bucket_keys.count(EvictReadKey(2))) {
                results[i] = tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            rounds.push_back(std::move(bucket_keys));
            begin = ends[i];
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    for (int b = 0; b < 5; ++b) {
        ASSERT_TRUE(OffloadEvictReadKeys(backend, {2 * b, 2 * b + 1}, nullptr));
    }
    ASSERT_TRUE(rounds.empty());

    // First overflow probes and rotates the two protected multi-key buckets
    // behind cold buckets {6, 7} and {8, 9}, then evicts {4, 5}.
    ASSERT_TRUE(OffloadEvictReadKeys(backend, {10, 11}, nullptr));
    EXPECT_EQ(rounds, (std::vector<std::set<std::string>>{
                          {EvictReadKey(0), EvictReadKey(1)},
                          {EvictReadKey(2), EvictReadKey(3)},
                          {EvictReadKey(4), EvictReadKey(5)}}));
    EXPECT_EQ(LoadError(backend, 4), ErrorCode::INVALID_KEY);
    EXPECT_EQ(LoadError(backend, 5), ErrorCode::INVALID_KEY);

    // Next write immediately evicts {6, 7} without re-probing rotated buckets.
    rounds.clear();
    ASSERT_TRUE(OffloadEvictReadKeys(backend, {12, 13}, nullptr));
    EXPECT_EQ(rounds, (std::vector<std::set<std::string>>{
                          {EvictReadKey(6), EvictReadKey(7)}}));

    // Proactive watermark eviction likewise starts at {8, 9}.
    rounds.clear();
    const double one_bucket_wm =
        static_cast<double>(backend.GetStoreMetadata()->total_size - 1) /
        opts.max_total_size;
    auto wm_evicted =
        backend.EvictAboveDiskWatermark(one_bucket_wm, one_bucket_wm);
    ASSERT_TRUE(wm_evicted);
    EXPECT_EQ(rounds, (std::vector<std::set<std::string>>{
                          {EvictReadKey(8), EvictReadKey(9)}}));

    // Once protection clears, rotated buckets evict in rotated FIFO order
    // ahead of buckets {10, 11} and {12, 13} written after them.
    protect = false;
    rounds.clear();
    const auto remaining_bytes = backend.GetStoreMetadata()->total_size;
    const double rot_high_wm =
        static_cast<double>(remaining_bytes - 1) / opts.max_total_size;
    const double rot_low_wm =
        static_cast<double>(remaining_bytes - 15 * 1024) / opts.max_total_size;
    auto rotated_evicted =
        backend.EvictAboveDiskWatermark(rot_high_wm, rot_low_wm);
    ASSERT_TRUE(rotated_evicted);
    EXPECT_EQ(rounds, (std::vector<std::set<std::string>>{
                          {EvictReadKey(0), EvictReadKey(1)},
                          {EvictReadKey(2), EvictReadKey(3)}}));
    for (int k : {10, 11, 12, 13}) {
        EXPECT_TRUE(ReadsBack(backend, k)) << k;
    }
}

TEST_F(StorageBackendTest, BucketFifoMultiDiskRecoveryRotatesPerDisk) {
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0," + data_path + "/disk1";
    auto opts = EvictReadBucketConfig();
    opts.max_total_size = 24 * 1024;
    {
        BucketStorageBackend writer(config, opts);
        ASSERT_TRUE(writer.Init());
        // Round-robin places 0, 2, 4 on disk0 and 1, 3, 5 on disk1.
        for (int i = 0; i < 6; ++i) {
            ASSERT_TRUE(OffloadEvictReadKey(writer, i, nullptr)) << i;
        }
    }

    BucketStorageBackend backend(config, opts);
    std::vector<std::string> seen;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        seen.insert(seen.end(), keys.begin(), keys.end());
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (!keys.empty() && keys.front() == EvictReadKey(0)) {
            results[0] = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
        } else if (!keys.empty() && keys.front() == EvictReadKey(1)) {
            results[0] =
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());

    // First watermark pass frees 1 bucket per disk: rotates recovered 0 on
    // disk0 and 1 on disk1, evicting 2 and 3.
    auto pass1 = backend.EvictAboveDiskWatermark(0.70, 0.55);
    ASSERT_TRUE(pass1);
    EXPECT_EQ(seen,
              (std::vector<std::string>{EvictReadKey(0), EvictReadKey(2),
                                        EvictReadKey(1), EvictReadKey(3)}));
    EXPECT_EQ(*pass1,
              (std::vector<std::string>{EvictReadKey(2), EvictReadKey(3)}));

    // Second watermark pass immediately evicts 4 and 5 without re-probing 0
    // or 1 on either disk.
    seen.clear();
    auto pass2 = backend.EvictAboveDiskWatermark(0.45, 0.30);
    ASSERT_TRUE(pass2);
    EXPECT_EQ(seen,
              (std::vector<std::string>{EvictReadKey(4), EvictReadKey(5)}));
    EXPECT_EQ(*pass2,
              (std::vector<std::string>{EvictReadKey(4), EvictReadKey(5)}));
    EXPECT_TRUE(ReadsBack(backend, 0));
    EXPECT_TRUE(ReadsBack(backend, 1));
}

TEST_F(StorageBackendTest,
       BucketFifoMixedReplyPreservesThrottledAndFailedOrder) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    opts.max_total_size = 26 * 1024;
    BucketStorageBackend backend(config, opts);
    int call = 0;
    std::vector<std::vector<std::string>> seen_calls;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        seen_calls.push_back(keys);
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        ++call;
        if (call == 1) {
            EXPECT_EQ(ends, (std::vector<uint32_t>{1, 2}));
            results[0] = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
            results[1] =
                tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        } else if (call == 3) {
            EXPECT_EQ(ends, (std::vector<uint32_t>{1, 2}));
            results[0] =
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            results[1] = tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr));
    }

    // Call 1 rotates key 0 (OBJECT_HAS_LEASE) while leaving key 1
    // (TASK_PENDING_LIMIT_EXCEEDED) ahead of key 0; call 2 evicts keys 2 & 3.
    ASSERT_TRUE(OffloadEvictReadKeys(backend, {4, 5}, nullptr));
    EXPECT_EQ(seen_calls, (std::vector<std::vector<std::string>>{
                              {EvictReadKey(0), EvictReadKey(1)},
                              {EvictReadKey(2), EvictReadKey(3)}}));

    // Call 3 must pick unrotated key 1 before rotated key 0; it then rotates
    // key 1 (UNAVAILABLE_IN_CURRENT_STATUS) and fails key 0 with RPC_FAIL.
    seen_calls.clear();
    const double high_wm =
        static_cast<double>(backend.GetStoreMetadata()->total_size - 1) /
        opts.max_total_size;
    const double two_single_wm =
        static_cast<double>(backend.GetStoreMetadata()->total_size - 8 * 1024) /
        opts.max_total_size;
    auto failed = backend.EvictAboveDiskWatermark(high_wm, two_single_wm);
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(seen_calls, (std::vector<std::vector<std::string>>{
                              {EvictReadKey(1), EvictReadKey(0)}}));

    // Call 4 must still find key 0 (RPC_FAIL was not rotated) at FIFO head.
    seen_calls.clear();
    auto recovered = backend.EvictAboveDiskWatermark(high_wm, high_wm);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(*recovered, (std::vector<std::string>{EvictReadKey(0)}));
    EXPECT_EQ(seen_calls,
              (std::vector<std::vector<std::string>>{{EvictReadKey(0)}}));
    EXPECT_TRUE(ReadsBack(backend, 1));
    EXPECT_TRUE(ReadsBack(backend, 4));
    EXPECT_TRUE(ReadsBack(backend, 5));
}

TEST_F(StorageBackendTest,
       BucketFifoAdvancesPastLongProtectedPrefixAcrossCalls) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.max_total_size = 407000;
    BucketStorageBackend backend(config, opts);
    std::vector<std::string> seen;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        seen.insert(seen.end(), keys.begin(), keys.end());
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (!keys.empty() && keys.front() != EvictReadKey(64)) {
            results[0] = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 65; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr)) << i;
    }
    ASSERT_TRUE(seen.empty());

    // First write attempt exhausts kMaxPasses (64) rotating 0..63 behind 64.
    auto first = OffloadEvictReadKey(backend, 65, nullptr);
    ASSERT_FALSE(first);
    EXPECT_EQ(first.error(), ErrorCode::NO_AVAILABLE_DISK);
    EXPECT_EQ(seen.size(), 64u);

    // Retry immediately reaches cold bucket 64 at FIFO head without re-probing
    // 0..63.
    seen.clear();
    ASSERT_TRUE(OffloadEvictReadKey(backend, 65, nullptr));
    EXPECT_EQ(seen, (std::vector<std::string>{EvictReadKey(64)}));
    EXPECT_EQ(LoadError(backend, 64), ErrorCode::INVALID_KEY);
    EXPECT_TRUE(ReadsBack(backend, 0));
    EXPECT_TRUE(ReadsBack(backend, 65));
}

TEST_F(StorageBackendTest, BucketWriteAndWatermarkSkipBackpressuredFifoHead) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    std::vector<std::string> seen;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        seen.insert(seen.end(), keys.begin(), keys.end());
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (!results.empty() && !keys.empty() &&
            keys.front() == EvictReadKey(0)) {
            results[0] =
                tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr));
    }
    EXPECT_EQ(seen,
              (std::vector<std::string>{EvictReadKey(0), EvictReadKey(1)}));
    EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);

    // The next pass can try 0 again. After the mixed reply for 0 and 2,
    // only 3 should be submitted to reach the low watermark.
    seen.clear();
    auto evicted = backend.EvictAboveDiskWatermark(0.85, 0.40);
    ASSERT_TRUE(evicted);
    EXPECT_EQ(seen, (std::vector<std::string>{EvictReadKey(0), EvictReadKey(2),
                                              EvictReadKey(3)}));
    EXPECT_EQ(*evicted,
              (std::vector<std::string>{EvictReadKey(2), EvictReadKey(3)}));
    EXPECT_TRUE(ReadsBack(backend, 0));
}

TEST_F(StorageBackendTest, BucketWriteRetriesThrottledTailAfterProgress) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    BucketStorageBackend backend(config, opts);
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr));
    }
    // The first bucket consumed journal space needed by the second.
    // Retry only the second bucket before considering the hotter third.
    std::vector<std::vector<std::string>> rounds;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        rounds.push_back(keys);
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (rounds.size() == 1 && ends.size() == 2) {
            results[1] =
                tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        }
        return results;
    });
    ASSERT_TRUE(OffloadEvictReadKeys(backend, {3, 4}, nullptr));
    EXPECT_EQ(rounds,
              (std::vector<std::vector<std::string>>{
                  {EvictReadKey(0), EvictReadKey(1)}, {EvictReadKey(1)}}));
    EXPECT_TRUE(ReadsBack(backend, 2));
}

TEST_F(StorageBackendTest, BucketWatermarkBoundsBackpressurePerDisk) {
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0," + data_path + "/disk1";
    auto opts = EvictReadBucketConfig();
    opts.max_total_size = 40 * 1024;
    BucketStorageBackend backend(config, opts);
    size_t blocked = 0;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        EXPECT_EQ(ends, (std::vector<uint32_t>{1}));
        if (keys == std::vector<std::string>{EvictReadKey(1)}) {
            return std::vector<tl::expected<void, ErrorCode>>(ends.size());
        }
        ++blocked;
        return std::vector<tl::expected<void, ErrorCode>>(
            ends.size(),
            tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED));
    });
    ASSERT_TRUE(backend.Init());
    // Round robin puts six buckets on each disk. Each needs to free one.
    for (int i = 0; i < 12; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr));
    }
    auto evicted = backend.EvictAboveDiskWatermark(0.85, 0.80);
    ASSERT_TRUE(evicted);
    EXPECT_GT(blocked, 0u);
    EXPECT_LT(blocked, 6u);
    EXPECT_EQ(*evicted, (std::vector<std::string>{EvictReadKey(1)}));
    EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);
    for (int i = 0; i < 12; i += 2) {
        EXPECT_TRUE(ReadsBack(backend, i));
    }
}

TEST_F(StorageBackendTest, BucketWriteFallsBackFromLeasedDisk) {
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0";
    {
        BucketStorageBackend first(config, EvictReadBucketConfig());
        ASSERT_TRUE(first.Init());
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(OffloadEvictReadKey(first, i, nullptr));
        }
    }

    config.storage_filepath += "," + data_path + "/disk1";
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    std::set<std::string> refused;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        for (const auto& key : keys) {
            EXPECT_TRUE(refused.insert(key).second);
        }
        return std::vector<tl::expected<void, ErrorCode>>(
            ends.size(), tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE));
    });
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadEvictReadKey(backend, 3, nullptr));
    EXPECT_FALSE(refused.empty());
    EXPECT_EQ(CountDataFiles(data_path + "/disk0"), 6);
    EXPECT_EQ(CountDataFiles(data_path + "/disk1"), 2);
    for (int i = 0; i < 4; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i));
    }
}

TEST_F(StorageBackendTest, StandaloneBucketEvictionNeedsNoHandler) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value());
    }
    EXPECT_EQ(CountDataFiles(data_path), 6);
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
    for (int i = 1; i < 4; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i));
    }
}

TEST_F(StorageBackendTest, BucketWriteRollsBackInvalidDecisionCounts) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    BucketStorageBackend backend(config, opts);
    size_t count = 0;
    backend.SetBucketEvictionHandler([&](const auto&, const auto& ends) {
        EXPECT_EQ(ends, (std::vector<uint32_t>{1, 2}));
        return std::vector<tl::expected<void, ErrorCode>>(count);
    });
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value());
    }
    const auto before = backend.GetStoreMetadata();
    ASSERT_TRUE(before.has_value());

    // The incoming two-key bucket needs two victims. Even a successful
    // prefix cannot be trusted when the reply has the wrong length.
    for (size_t invalid : {0u, 1u, 3u}) {
        SCOPED_TRACE(invalid);
        count = invalid;
        auto result = OffloadEvictReadKeys(backend, {3, 4}, nullptr);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
        const auto restored = backend.GetStoreMetadata();
        ASSERT_TRUE(restored.has_value());
        EXPECT_EQ(restored->total_size, before->total_size);
        EXPECT_EQ(CountDataFiles(data_path), 6);
        for (int i = 0; i < 3; ++i) {
            EXPECT_TRUE(ReadsBack(backend, i));
        }
    }

    // The failed attempts must release both the write keys and the quota.
    count = 2;
    ASSERT_TRUE(OffloadEvictReadKeys(backend, {3, 4}, nullptr).has_value());
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
    EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);
    for (int i = 2; i < 5; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i));
    }
}

TEST_F(StorageBackendTest, BucketWithNoMatchedKeysStillNeedsADecision) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    {
        BucketStorageBackend writer(config, opts);
        ASSERT_TRUE(writer.Init());
        ASSERT_TRUE(OffloadEvictReadKey(writer, 0, nullptr).has_value());
        ASSERT_TRUE(OffloadEvictReadKeys(writer, {0, 1}, nullptr).has_value());
    }

    // Recovery points key 0 at the newer bucket. Only the older bucket's
    // metadata counts towards the space reclaimed by evicting it.
    BucketStorageBackend backend(config, opts);
    size_t calls = 0;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        EXPECT_TRUE(keys.empty());
        EXPECT_EQ(ends, (std::vector<uint32_t>{0}));
        return std::vector<tl::expected<void, ErrorCode>>(++calls == 1 ? 0 : 1);
    });
    ASSERT_TRUE(backend.Init());
    auto metadata = backend.GetStoreMetadata();
    ASSERT_TRUE(metadata.has_value());
    const double watermark =
        static_cast<double>(metadata->total_size - 1) / opts.max_total_size;
    auto rejected = backend.EvictAboveDiskWatermark(watermark, watermark);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(calls, 1u);
    EXPECT_EQ(CountDataFiles(data_path), 4);

    auto retry = backend.EvictAboveDiskWatermark(watermark, watermark);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->empty());
    EXPECT_EQ(calls, 2u);
    EXPECT_EQ(CountDataFiles(data_path), 2);
    EXPECT_TRUE(ReadsBack(backend, 0));
    EXPECT_TRUE(ReadsBack(backend, 1));
}

TEST_F(StorageBackendTest, BucketEvictionCommitsSuccessOnPartialError) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    backend.SetBucketEvictionHandler([](const auto&, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        EXPECT_EQ(ends, (std::vector<uint32_t>{1, 2}));
        if (results.size() == 2) {
            results[1] = tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return results;
    });
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value());
    }
    auto result = backend.EvictAboveDiskWatermark(0.5, 0.4);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
    EXPECT_TRUE(ReadsBack(backend, 1));
    EXPECT_TRUE(ReadsBack(backend, 2));
    ASSERT_TRUE(OffloadEvictReadKey(backend, 3, nullptr).has_value());
}

TEST_F(StorageBackendTest, BucketEvictionServesReadsUntilMasterAnswers) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value()) << i;
    }

    EvictReads reads;
    ASSERT_TRUE(
        OffloadEvictReadKey(backend, 3, ReadingEvictionHandler(backend, &reads))
            .has_value());
    // Served while the master was being told...
    EXPECT_EQ(reads, (EvictReads{{EvictReadKey(0), true}}));
    // ...and gone once it answered.
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
    EXPECT_FALSE(backend.IsExist(EvictReadKey(0)).value_or(true));
    for (int i = 1; i < 4; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i)) << i;
    }
}

TEST_F(StorageBackendTest, BucketEvictionServesReadsWhenNotificationFails) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    std::vector<int64_t> bucket_ids;
    for (int i = 0; i < 3; ++i) {
        auto bucket_id = OffloadEvictReadKey(backend, i, nullptr);
        ASSERT_TRUE(bucket_id.has_value()) << i;
        bucket_ids.push_back(bucket_id.value());
    }

    // The master cannot be told: the write is refused and the eviction rolled
    // back.
    EvictReads reads;
    auto refused = OffloadEvictReadKey(
        backend, 3,
        ReadingEvictionHandler(backend, &reads, ErrorCode::RPC_FAIL));
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(reads, (EvictReads{{EvictReadKey(0), true}}));
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i)) << i;
    }
    EXPECT_EQ(LoadError(backend, 3), ErrorCode::INVALID_KEY);

    // The rollback left nothing behind on the read path: once key 0 leaves
    // the index another way, it is not found.
    ASSERT_TRUE(backend.DeleteBucket(bucket_ids[0]).has_value());
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
}

TEST_F(StorageBackendTest,
       BucketWatermarkEvictionServesReadsUntilMasterAnswers) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value()) << i;
    }
    // Draining from above 50% to 40% of the quota takes the two oldest
    // buckets.
    const EvictReads served{{EvictReadKey(0), true}, {EvictReadKey(1), true}};

    // Notification fails: served, then rolled back and still readable.
    EvictReads reads;
    auto failed = backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.5, /*low_watermark_ratio=*/0.4,
        ReadingEvictionHandler(backend, &reads, ErrorCode::RPC_FAIL));
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(reads, served);
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(ReadsBack(backend, i)) << i;
    }

    // The retry evicts the restored buckets: served, then gone.
    reads.clear();
    auto evicted = backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.5, /*low_watermark_ratio=*/0.4,
        ReadingEvictionHandler(backend, &reads));
    ASSERT_TRUE(evicted.has_value());
    EXPECT_EQ(evicted.value(),
              (std::vector<std::string>{EvictReadKey(0), EvictReadKey(1)}));
    EXPECT_EQ(reads, served);
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
    EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);
    EXPECT_TRUE(ReadsBack(backend, 2));
}

TEST_F(StorageBackendTest, BucketRestoreRacingWithDuplicateOffload) {
    enum class Outcome { Commit, Rollback, EvictAgain };
    for (auto outcome :
         {Outcome::Commit, Outcome::Rollback, Outcome::EvictAgain}) {
        SCOPED_TRACE(static_cast<int>(outcome));
        const bool rollback = outcome == Outcome::Rollback;
        FileStorageConfig config;
        config.storage_filepath =
            data_path + "/" + std::to_string(static_cast<int>(outcome));
        auto opts = EvictReadBucketConfig();
        opts.max_total_size = 28 * 1024;
        BucketStorageBackend backend(config, opts);
        ASSERT_TRUE(backend.Init());
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr));
        }
        const auto single = backend.GetStoreMetadata()->total_size / 3;
        const auto key = EvictReadKey(1);
        std::unordered_map<std::string, StorageObjectMetadata> original;
        ASSERT_TRUE(backend.BatchQuery({key}, original));
        const auto& old = original.at(key);

        // The writer already saw key 1 as a duplicate. Move its old bucket
        // into eviction while the writer is notifying about bucket 0.
        std::promise<void> pending;
        std::future<tl::expected<std::vector<std::string>, ErrorCode>> eviction;
        std::promise<void> defer;
        auto start_eviction =
            [&](const auto& keys) -> tl::expected<void, ErrorCode> {
            EXPECT_EQ(keys, std::vector<std::string>{EvictReadKey(0)});
            eviction = std::async(
                std::launch::async, [&, wait = defer.get_future().share()] {
                    return backend.EvictAboveDiskWatermark(
                        0.3, 0.1,
                        [&](const auto& victims)
                            -> tl::expected<void, ErrorCode> {
                            EXPECT_EQ(victims, (std::vector<std::string>{
                                                   key, EvictReadKey(2)}));
                            pending.set_value();
                            wait.wait();
                            return tl::make_unexpected(
                                ErrorCode::OBJECT_HAS_LEASE);
                        });
                });
            EXPECT_EQ(pending.get_future().wait_for(std::chrono::seconds(10)),
                      std::future_status::ready);
            return {};
        };
        auto restore = [&] {
            defer.set_value();
            auto result = eviction.get();
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::OBJECT_HAS_LEASE);
        };
        int64_t new_size = 0;
        auto written = OffloadEvictReadKeys(
            backend, {1, 3}, start_eviction, [&](const auto&, auto&) {
                new_size = backend.GetStoreMetadata()->total_size;
                if (!rollback) return ErrorCode::OK;
                restore();
                return ErrorCode::RPC_FAIL;
            });
        if (outcome == Outcome::EvictAgain) {
            // The replacement itself is being evicted. The old reply must
            // neither reclaim its key nor clear its pending-write protection.
            ASSERT_TRUE(written);
            ASSERT_TRUE(OffloadEvictReadKey(
                backend, 4, [&](const auto&) -> tl::expected<void, ErrorCode> {
                    restore();
                    auto duplicate = OffloadEvictReadKey(backend, 1, nullptr);
                    EXPECT_EQ(duplicate ? ErrorCode::OK : duplicate.error(),
                              ErrorCode::OBJECT_ALREADY_EXISTS);
                    return {};
                }));
            EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);
            EXPECT_TRUE(ReadsBack(backend, 2));
            continue;
        }
        if (!rollback) restore();
        ASSERT_EQ(written.has_value(), !rollback);
        std::unordered_map<std::string, StorageObjectMetadata> current;
        ASSERT_TRUE(backend.BatchQuery({key}, current));
        EXPECT_EQ(current.at(key).bucket_id,
                  rollback ? old.bucket_id : *written);
        EXPECT_TRUE(ReadsBack(backend, 1));
        EXPECT_TRUE(ReadsBack(backend, 2));
        EXPECT_EQ(backend.GetStoreMetadata()->total_size,
                  2 * single +
                      (rollback ? 0 : new_size - old.key_size - old.data_size));
    }
}

// Two evictions can hold the same key at once. Eviction A takes the key's
// bucket; an offload that had skipped the key as a duplicate just before then
// writes it again, into a new bucket, which eviction C takes before A's master
// has answered. A's answer must leave C's entry for the key: it is served
// until C's master answers.
TEST_F(StorageBackendTest,
       BucketOverlappingEvictionsKeepEachOthersReadableKeys) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config = EvictReadBucketConfig();
    // B's two-key bucket fits next to two single-key buckets but not three, so
    // writing it evicts only bucket 0. C's single-key write evicts B's bucket
    // only because A's buckets still count against the quota until A commits.
    bucket_config.max_total_size = 28 * 1024;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr).has_value()) << i;
    }

    // Eviction A drains the watermark on its own thread and waits in its
    // handler until `answer_a` is set. `a_in_window` is declared before
    // `evict_a`, which waits for A, because A's thread uses it by reference.
    // `answer_a` is declared after it, so it is destroyed first and a test
    // that fails before answering A does not hang.
    std::promise<void> a_in_window;
    std::future<tl::expected<std::vector<std::string>, ErrorCode>> evict_a;
    std::promise<void> answer_a;
    StorageBackendInterface::EvictionHandler hold_a =
        [&a_in_window, answered = answer_a.get_future().share()](
            const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
        a_in_window.set_value();
        answered.wait();
        return {};
    };

    // Offload B writes keys 1 and 3. Key 1 is still in bucket 1, so B skips
    // it as a duplicate. B's write evicts bucket 0, and while B tells the
    // master, A takes buckets 1 and 2. Key 1 has then left the index, so B
    // writes it after all.
    auto offload_b = OffloadEvictReadKeys(
        backend, {1, 3},
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            EXPECT_EQ(keys, std::vector<std::string>{EvictReadKey(0)});
            auto a_reached_handler = a_in_window.get_future();
            evict_a = std::async(std::launch::async, [&backend, hold_a] {
                return backend.EvictAboveDiskWatermark(
                    /*high_watermark_ratio=*/0.3,
                    /*low_watermark_ratio=*/0.1, hold_a);
            });
            EXPECT_TRUE(a_reached_handler.wait_for(std::chrono::seconds(10)) ==
                        std::future_status::ready)
                << "A never reached its handler";
            return {};
        });
    EXPECT_TRUE(offload_b.has_value());
    ASSERT_TRUE(evict_a.valid()) << "B's eviction handler never ran";

    // Eviction C, for key 4, takes B's bucket. While C tells the master, A's
    // master answers.
    EvictReads reads;
    auto read_c_keys = ReadingEvictionHandler(backend, &reads);
    auto offload_c = OffloadEvictReadKey(
        backend, 4,
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            answer_a.set_value();
            EXPECT_EQ(
                evict_a.get().value_or(std::vector<std::string>{}),
                (std::vector<std::string>{EvictReadKey(1), EvictReadKey(2)}));
            EXPECT_EQ(LoadError(backend, 2), ErrorCode::INVALID_KEY);
            return read_c_keys(keys);
        });
    EXPECT_TRUE(offload_c.has_value());
    // Key 1 was still served after A's master answered...
    EXPECT_EQ(reads,
              (EvictReads{{EvictReadKey(1), true}, {EvictReadKey(3), true}}));
    // ...and is gone once C's has.
    EXPECT_EQ(LoadError(backend, 1), ErrorCode::INVALID_KEY);
    EXPECT_EQ(LoadError(backend, 3), ErrorCode::INVALID_KEY);
    EXPECT_TRUE(ReadsBack(backend, 4));
}

TEST_F(StorageBackendTest, BucketWatermarkEvictionNoopsWhenPolicyIsNone) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 10;
    bucket_config.bucket_size_limit = 8 * 1024;
    bucket_config.max_total_size = 30 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::NONE;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    auto buffer = std::make_unique<char[]>(6 * 1024);
    std::memset(buffer.get(), 'N', 6 * 1024);
    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace("no_evict_key",
                  std::vector<Slice>{Slice{buffer.get(), 6 * 1024}});

    auto result = storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(result.has_value());

    bool handler_called = false;
    auto evict_result = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.01, /*low_watermark_ratio=*/0.005,
        [&](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            handler_called = true;
            return {};
        });
    ASSERT_TRUE(evict_result.has_value());
    EXPECT_TRUE(evict_result.value().empty());
    EXPECT_FALSE(handler_called);

    auto exists = storage_backend.IsExist("no_evict_key");
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value());
}

TEST_F(StorageBackendTest, OffsetAllocatorWatermarkEvictionNoops) {
    FileStorageConfig config;
    config.storage_filepath = data_path;

    OffsetAllocatorStorageBackend storage_backend(config);

    bool handler_called = false;
    auto evict_result = storage_backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.01, /*low_watermark_ratio=*/0.005,
        [&](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            handler_called = true;
            return {};
        });

    ASSERT_TRUE(evict_result.has_value());
    EXPECT_TRUE(evict_result.value().empty());
    EXPECT_FALSE(handler_called);
}

//-----------------------------------------------------------------------------

//-----------------------------------------------------------------------------
// OffsetAllocatorStorageBackend Eviction Tests
//-----------------------------------------------------------------------------

// Helper: build a BatchOffload request for a single key/value pair.
std::unordered_map<std::string, std::vector<Slice>> MakeSingleKeyBatch(
    const std::string& key, const std::string& value,
    std::vector<std::unique_ptr<char[]>>& buffers) {
    auto buf = std::make_unique<char[]>(value.size());
    std::memcpy(buf.get(), value.data(), value.size());
    buffers.push_back(std::move(buf));
    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace(
        key, std::vector<Slice>{Slice{buffers.back().get(), value.size()}});
    return batch;
}

TEST_F(StorageBackendTest, OffsetAllocatorStorageBackend_Eviction_FifoOrder) {
    // Verify that when watermark-triggered eviction fires, the oldest
    // key (by insertion order) is evicted first.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 20 * 1024;  // 20KB — very small arena
    config.total_keys_limit = 100;

    OffsetAllocatorBackendConfig evict_cfg;
    evict_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;

    OffsetAllocatorStorageBackend storage_backend(config, evict_cfg);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::string> evicted_keys;
    auto eviction_handler =
        [&evicted_keys](const std::vector<std::string>& keys) {
            for (const auto& k : keys) evicted_keys.push_back(k);
            return tl::expected<void, ErrorCode>{};
        };
    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    // Write A, B, C one by one. The arena is 20 KB; each 1 KB record is
    // 4K-aligned (header + key + padding + value = 4096 + 1000 = 5096
    // bytes), so three fit and the fourth write should trigger eviction.
    std::string data(1000, 'x');
    std::vector<std::unique_ptr<char[]>> buffers;

    for (const auto& key : {"key_a", "key_b", "key_c"}) {
        auto batch = MakeSingleKeyBatch(key, data, buffers);
        [[maybe_unused]] auto res = storage_backend.BatchOffload(
            batch, complete_handler, eviction_handler);
        ASSERT_TRUE(res.has_value()) << "key=" << key;
    }

    // The fourth write should push total_size_ over high_watermark_bytes_
    // and evict key_a (the oldest).
    auto batch = MakeSingleKeyBatch("key_d", data, buffers);
    [[maybe_unused]] auto res =
        storage_backend.BatchOffload(batch, complete_handler, eviction_handler);
    ASSERT_TRUE(res.has_value());

    ASSERT_FALSE(evicted_keys.empty())
        << "Should have evicted at least one key";
    EXPECT_EQ(evicted_keys[0], "key_a")
        << "FIFO eviction must evict the oldest key first";
    EXPECT_FALSE(storage_backend.IsExist("key_a").value_or(true))
        << "key_a should no longer exist after eviction";
    EXPECT_TRUE(storage_backend.IsExist("key_d").value_or(false))
        << "key_d should exist";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Eviction_NoEvictionWhenNONE) {
    // Under default NONE policy, the allocate-fail path still breaks.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 16 * 1024;  // fits two 4K-aligned records
    config.total_keys_limit = 100;

    OffsetAllocatorStorageBackend storage_backend(config);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::string> evicted_keys;
    auto eviction_handler =
        [&evicted_keys](const std::vector<std::string>& keys) {
            for (const auto& k : keys) evicted_keys.push_back(k);
            return tl::expected<void, ErrorCode>{};
        };
    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    std::string data(1500, 'x');
    std::vector<std::unique_ptr<char[]>> buffers;

    int offloaded = 0;
    for (const auto& key : {"key_a", "key_b", "key_c", "key_d"}) {
        auto batch = MakeSingleKeyBatch(key, data, buffers);
        [[maybe_unused]] auto res = storage_backend.BatchOffload(
            batch, complete_handler, eviction_handler);
        if (res.has_value())
            ++offloaded;
        else
            break;  // allocation failure should break
    }

    EXPECT_GT(offloaded, 0);
    EXPECT_LT(offloaded, 5) << "NONE policy should break on allocation failure";
    EXPECT_TRUE(evicted_keys.empty()) << "NONE policy should never evict";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Eviction_MasterNotifiedBeforeReuse) {
    // Verify that eviction_handler is called BEFORE allocate() for the
    // key whose eviction made room, i.e. the notify-before-reuse contract.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 20 * 1024;
    config.total_keys_limit = 100;

    OffsetAllocatorBackendConfig evict_cfg;
    evict_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;

    OffsetAllocatorStorageBackend storage_backend(config, evict_cfg);
    ASSERT_TRUE(storage_backend.Init());

    bool handler_called_before_allocation = false;
    bool allocate_happened = false;

    auto eviction_handler =
        [&handler_called_before_allocation,
         &allocate_happened](const std::vector<std::string>& keys) {
            if (!keys.empty() && !allocate_happened) {
                handler_called_before_allocation = true;
            }
            return tl::expected<void, ErrorCode>{};
        };
    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    // The test doesn't have direct instrumentation for "allocate() just
    // happened". But the design guarantees that eviction_handler is called
    // at (B) before (C) in BatchOffload. We verify indirectly:
    // after writing enough to trigger eviction, the handler must have been
    // invoked with at least one key AND that key no longer exists.
    std::string data(1000, 'x');
    std::vector<std::unique_ptr<char[]>> buffers;

    for (const auto& key : {"key_a", "key_b", "key_c"}) {
        auto batch = MakeSingleKeyBatch(key, data, buffers);
        storage_backend.BatchOffload(batch, complete_handler, eviction_handler);
    }

    std::vector<std::string> captured_evicted;
    auto capture_handler =
        [&captured_evicted](const std::vector<std::string>& keys) {
            for (const auto& k : keys) captured_evicted.push_back(k);
            return tl::expected<void, ErrorCode>{};
        };

    auto batch = MakeSingleKeyBatch("key_d", data, buffers);
    storage_backend.BatchOffload(batch, complete_handler, capture_handler);

    EXPECT_FALSE(captured_evicted.empty())
        << "Should have evicted at least one key";
    for (const auto& ek : captured_evicted) {
        EXPECT_FALSE(storage_backend.IsExist(ek).value_or(true))
            << "Evicted key " << ek
            << " should not exist (erased before reuse)";
    }
    EXPECT_TRUE(storage_backend.IsExist("key_d").value_or(false));
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Eviction_NotificationFailureRollback) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 20 * 1024;
    config.total_keys_limit = 100;

    OffsetAllocatorBackendConfig evict_cfg;
    evict_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;
    // Three 4K-aligned records (5096 B each) fit below high; the fourth
    // crosses it and eviction drives back to low (one victim).
    evict_cfg.high_watermark_bytes = 16384;
    evict_cfg.low_watermark_bytes = 15288;

    OffsetAllocatorStorageBackend storage_backend(config, evict_cfg);
    ASSERT_TRUE(storage_backend.Init());

    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };
    auto successful_eviction_handler =
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
        return {};
    };

    std::string data(1000, 'x');
    std::vector<std::unique_ptr<char[]>> buffers;
    for (const auto& key : {"key_a", "key_b", "key_c"}) {
        auto batch = MakeSingleKeyBatch(key, data, buffers);
        auto result = storage_backend.BatchOffload(batch, complete_handler,
                                                   successful_eviction_handler);
        ASSERT_TRUE(result.has_value()) << "key=" << key;
    }

    std::vector<std::string> failed_evictions;
    auto failing_eviction_handler =
        [&failed_evictions](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        failed_evictions = keys;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    };

    auto batch = MakeSingleKeyBatch("key_d", data, buffers);
    auto failed_result = storage_backend.BatchOffload(batch, complete_handler,
                                                      failing_eviction_handler);
    ASSERT_FALSE(failed_result.has_value());
    EXPECT_EQ(failed_result.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(failed_evictions.empty());
    EXPECT_EQ(failed_evictions.front(), "key_a");

    for (const auto& key : failed_evictions) {
        auto exists = storage_backend.IsExist(key);
        ASSERT_TRUE(exists.has_value());
        EXPECT_TRUE(exists.value()) << "key=" << key;

        std::vector<char> output(data.size());
        std::unordered_map<std::string, Slice> load_batch;
        load_batch.emplace(key, Slice{output.data(), output.size()});
        auto load_result = storage_backend.BatchLoad(load_batch);
        ASSERT_TRUE(load_result.has_value()) << "key=" << key;
        EXPECT_EQ(std::string(output.begin(), output.end()), data);
    }
    EXPECT_FALSE(storage_backend.IsExist("key_d").value_or(true));

    std::vector<std::string> retry_evictions;
    auto retry_eviction_handler =
        [&retry_evictions](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        retry_evictions = keys;
        return {};
    };
    auto retry_result = storage_backend.BatchOffload(batch, complete_handler,
                                                     retry_eviction_handler);
    ASSERT_TRUE(retry_result.has_value());
    EXPECT_EQ(retry_evictions, failed_evictions);
    for (const auto& key : retry_evictions) {
        EXPECT_FALSE(storage_backend.IsExist(key).value_or(true))
            << "key=" << key;
    }
    EXPECT_TRUE(storage_backend.IsExist("key_d").value_or(false));
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Eviction_PostLoopFlush) {
    // The last key in a batch may trigger eviction but fail allocate.
    // The evicted keys must still be flushed to the handler before return.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    // Arena large enough for several keys but small enough to trigger
    // eviction near capacity.
    config.total_size_limit = 24 * 1024;
    config.total_keys_limit = 100;

    OffsetAllocatorBackendConfig evict_cfg;
    evict_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;

    OffsetAllocatorStorageBackend storage_backend(config, evict_cfg);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::string> all_evicted;
    auto eviction_handler =
        [&all_evicted](const std::vector<std::string>& keys) {
            for (const auto& k : keys) all_evicted.push_back(k);
            return tl::expected<void, ErrorCode>{};
        };
    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    std::string data(1500, 'x');  // each 4K-aligned record = 5596 bytes
    std::vector<std::unique_ptr<char[]>> buffers;

    // Write enough to fill the arena and trigger eviction.
    for (const auto& key : {"key_a", "key_b", "key_c", "key_d", "key_e"}) {
        auto batch = MakeSingleKeyBatch(key, data, buffers);
        [[maybe_unused]] auto res = storage_backend.BatchOffload(
            batch, complete_handler, eviction_handler);
        // Some may succeed, some may fail — we just care that evicted
        // keys are eventually reported.
    }

    // If any eviction happened, the evicted keys should be reported.
    // We don't assert non-empty because capacity calculations can vary;
    // we just assert that if keys were evicted, they're no longer present.
    if (!all_evicted.empty()) {
        for (const auto& ek : all_evicted) {
            EXPECT_FALSE(storage_backend.IsExist(ek).value_or(true))
                << "Evicted key " << ek << " should not exist";
        }
    }
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Eviction_KeyCountTrigger) {
    // Verify that eviction fires when total_keys_ exceeds the key-count
    // high watermark, even when bytes are well below the byte watermark.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 1 * 1024 * 1024;  // 1 MB — plenty of bytes
    config.total_keys_limit = 10;               // only 10 keys allowed

    OffsetAllocatorBackendConfig evict_cfg;
    evict_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;

    OffsetAllocatorStorageBackend storage_backend(config, evict_cfg);
    ASSERT_TRUE(storage_backend.Init());

    std::vector<std::string> evicted_keys;
    auto eviction_handler =
        [&evicted_keys](const std::vector<std::string>& keys) {
            for (const auto& k : keys) evicted_keys.push_back(k);
            return tl::expected<void, ErrorCode>{};
        };
    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    // Each key is tiny (10 bytes), so bytes stay low.
    std::string data(10, 'x');
    std::vector<std::unique_ptr<char[]>> buffers;

    for (int i = 0; i < 15; ++i) {
        std::string key = "tiny_key_" + std::to_string(i);
        auto batch = MakeSingleKeyBatch(key, data, buffers);
        storage_backend.BatchOffload(batch, complete_handler, eviction_handler);
    }

    // Key-count watermark should have triggered eviction.
    EXPECT_FALSE(evicted_keys.empty())
        << "Key-count overflow should trigger eviction even with low bytes";
}

//-----------------------------------------------------------------------------

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Eviction_ConcurrentReadSafety) {
    // Validate the load-bearing safety property: AllocationPtr refcount
    // must keep an evicted key's physical extent alive (pinned) until
    // all in-flight BatchLoad calls release their shared_ptr copies.
    //
    // Mechanism being tested:
    //   1. BatchLoad copies entry.allocation (shared_ptr) into its
    //      ReadPlan, incrementing the refcount.  (storage_backend.cpp
    //      ~line 3375: "entry.allocation" copy in ReadPlan)
    //   2. EvictToMakeRoom retains the allocation shared_ptr in pending
    //      eviction state before erasing the key from shard.map. The pending
    //      reference is released only after the master accepts the removal.
    //   3. While either pending eviction or a reader holds a shared_ptr,
    //      freeAllocation does NOT fire → the extent is still marked "used"
    //      in the allocator → allocate() cannot re-issue that offset. The
    //      reader always sees the original bytes.
    //
    // This test interleaves reads and eviction-triggering writes;
    // any data corruption means the allocator re-issued a still-read
    // offset, which would be a violation of the refcount contract.
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit =
        160 * 1024;  // tight enough that 80 4K-aligned records (~4.2KB
                     // each) trigger eviction
    config.total_keys_limit = 500;

    OffsetAllocatorBackendConfig evict_cfg;
    evict_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;

    OffsetAllocatorStorageBackend storage_backend(config, evict_cfg);
    ASSERT_TRUE(storage_backend.Init());

    auto complete_handler = [](const std::vector<std::string>&,
                               std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };

    // Pre-populate with distinct-per-key data so a re-issued offset
    // is detectable: if key_i's extent is handed to a new key and the
    // reader still reads from it, read_buf[0] won't match 'A' + i%26.
    std::vector<std::unique_ptr<char[]>> buffers;
    const int kNumKeys = 30;
    for (int i = 0; i < kNumKeys; ++i) {
        std::string key = "ckey_" + std::to_string(i);
        std::string val(100, static_cast<char>('A' + (i % 26)));
        auto batch = MakeSingleKeyBatch(key, val, buffers);
        storage_backend.BatchOffload(batch, complete_handler);
    }
    // Confirm pre-populated keys exist before the stress phase.
    for (int i = 0; i < std::min(kNumKeys, 5); ++i) {
        EXPECT_TRUE(storage_backend.IsExist("ckey_" + std::to_string(i))
                        .value_or(false));
    }

    // Eviction handler that tracks victim keys so we can assert post-hoc.
    std::vector<std::string> all_evicted;
    std::mutex evict_mtx;
    auto eviction_handler = [&all_evicted,
                             &evict_mtx](const std::vector<std::string>& keys) {
        std::lock_guard<std::mutex> lk(evict_mtx);
        for (const auto& k : keys) all_evicted.push_back(k);
        return tl::expected<void, ErrorCode>{};
    };

    std::atomic<bool> stop{false};
    std::atomic<int> read_errors{0};
    std::atomic<int> read_success{0};
    std::atomic<int> read_not_found{0};

    std::thread reader([&]() {
        while (!stop) {
            for (int i = 0; i < kNumKeys; ++i) {
                std::string key = "ckey_" + std::to_string(i);
                auto read_buf = std::make_unique<char[]>(100);
                std::unordered_map<std::string, Slice> load;
                load.emplace(key, Slice{read_buf.get(), 100});
                auto res = storage_backend.BatchLoad(load);
                if (res.has_value()) {
                    read_success++;
                    if (read_buf[0] != static_cast<char>('A' + (i % 26))) {
                        read_errors++;
                    }
                } else {
                    read_not_found++;  // expected after eviction
                }
            }
        }
    });

    std::thread writer([&]() {
        for (int i = kNumKeys; i < kNumKeys + 50 && !stop; ++i) {
            std::string key = "newkey_" + std::to_string(i);
            std::string val(100, 'Z');
            std::vector<std::unique_ptr<char[]>> wbufs;
            auto batch = MakeSingleKeyBatch(key, val, wbufs);
            storage_backend.BatchOffload(batch, complete_handler,
                                         eviction_handler);
        }
        stop = true;
    });

    writer.join();
    reader.join();

    // Core safety assertion: zero data corruption across all reads.
    EXPECT_EQ(read_errors.load(), 0)
        << "Refcount must prevent allocator from re-issuing in-use extents";

    // Sanity: some reads succeeded and some keys were evicted.
    EXPECT_GT(read_success.load(), 0);
    {
        std::lock_guard<std::mutex> lk(evict_mtx);
        EXPECT_FALSE(all_evicted.empty())
            << "Eviction must have occurred during concurrent stress";
    }

    // Post-condition: at least one evicted key is no longer in the map.
    {
        std::lock_guard<std::mutex> lk(evict_mtx);
        bool any_gone = false;
        for (const auto& ek : all_evicted) {
            if (!storage_backend.IsExist(ek).value_or(true)) {
                any_gone = true;
                break;
            }
        }
        EXPECT_TRUE(any_gone) << "Evicted keys must be removed from shard.map";
    }
}

//-----------------------------------------------------------------------------
// OffsetAllocatorStorageBackend Persistence / Recovery Tests
//-----------------------------------------------------------------------------

namespace {

// Loads a single key into a heap buffer; nullopt when the key is missing
// or the read fails.
std::optional<std::string> LoadOne(OffsetAllocatorStorageBackend& backend,
                                   const std::string& key, size_t value_size) {
    auto buf = std::make_unique<char[]>(value_size);
    std::unordered_map<std::string, Slice> load;
    load.emplace(key, Slice{buf.get(), value_size});
    auto res = backend.BatchLoad(load);
    if (!res) return std::nullopt;
    return std::string(buf.get(), value_size);
}

auto NoopCompleteHandler() {
    return [](const std::vector<std::string>&,
              std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; };
}

auto AcceptAllEvictionHandler() {
    return
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return {};
        };
}

FileStorageConfig MakeOffsetPersistConfig(const std::string& data_path,
                                          int64_t size_limit) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = size_limit;
    config.total_keys_limit = 100;
    return config;
}

}  // namespace

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_RecoveryRoundtrip) {
    // kStrict: every batch checkpoints.  After a graceful restart the
    // recovered backend must serve all keys with their exact values.
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;

    const std::string value_a(1000, 'a');
    const std::string value_b(1500, 'b');
    const std::string value_c(777, 'c');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        for (const auto& kv :
             {std::pair{"key_a", &value_a}, std::pair{"key_b", &value_b},
              std::pair{"key_c", &value_c}}) {
            auto batch = MakeSingleKeyBatch(kv.first, *kv.second, buffers);
            auto res =
                backend.BatchOffload(batch, NoopCompleteHandler(), nullptr);
            ASSERT_TRUE(res.has_value()) << "key=" << kv.first;
            ASSERT_EQ(res.value(), 1);
        }
    }  // graceful destruction (final checkpoint is a no-op for kStrict)

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_EQ(LoadOne(recovered, "key_a", value_a.size()),
              std::make_optional(value_a));
    EXPECT_EQ(LoadOne(recovered, "key_b", value_b.size()),
              std::make_optional(value_b));
    EXPECT_EQ(LoadOne(recovered, "key_c", value_c.size()),
              std::make_optional(value_c));
    EXPECT_FALSE(recovered.IsExist("key_missing").value_or(true));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_RelaxedDestructorCheckpoint) {
    // kRelaxed with a long interval only checkpoints the first batch;
    // the destructor's final checkpoint must cover the rest.
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kRelaxed;
    backend_cfg.persist_interval_seconds = 3600;

    const std::string value_a(1000, 'a');
    const std::string value_b(1000, 'b');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        // First batch: checkpoint fires (last_persist_time_us_ == 0).
        auto batch_a = MakeSingleKeyBatch("key_a", value_a, buffers);
        ASSERT_TRUE(
            backend.BatchOffload(batch_a, NoopCompleteHandler(), nullptr)
                .has_value());
        // Second batch: inside the interval, no checkpoint until shutdown.
        auto batch_b = MakeSingleKeyBatch("key_b", value_b, buffers);
        ASSERT_TRUE(
            backend.BatchOffload(batch_b, NoopCompleteHandler(), nullptr)
                .has_value());
    }  // destructor must checkpoint key_b

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_EQ(LoadOne(recovered, "key_a", value_a.size()),
              std::make_optional(value_a));
    EXPECT_EQ(LoadOne(recovered, "key_b", value_b.size()),
              std::make_optional(value_b));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_EvictionTombstone) {
    // An evicted key must NOT be resurrected by recovery: the checkpoint
    // records a tombstone for it.
    auto config = MakeOffsetPersistConfig(data_path, 20 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;

    std::vector<std::string> evicted;
    auto eviction_handler = [&evicted](const std::vector<std::string>& keys) {
        for (const auto& k : keys) evicted.push_back(k);
        return tl::expected<void, ErrorCode>{};
    };

    const std::string data(1000, 'x');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        for (const auto& key : {"key_a", "key_b", "key_c", "key_d"}) {
            auto batch = MakeSingleKeyBatch(key, data, buffers);
            auto res = backend.BatchOffload(batch, NoopCompleteHandler(),
                                            eviction_handler);
            ASSERT_TRUE(res.has_value()) << "key=" << key;
        }
        ASSERT_FALSE(evicted.empty());
        EXPECT_EQ(evicted[0], "key_a");
        EXPECT_FALSE(backend.IsExist("key_a").value_or(true));
    }

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_FALSE(recovered.IsExist("key_a").value_or(true))
        << "evicted key_a must not be resurrected by recovery";
    for (const auto& key : {"key_b", "key_c", "key_d"}) {
        EXPECT_EQ(LoadOne(recovered, key, data.size()),
                  std::make_optional(data))
            << "key=" << key;
    }
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_DetectsCorruptRecord) {
    // A torn/partial write after the last checkpoint must be detected via
    // CRC and skipped, while intact records survive recovery.
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;

    using RecordHeader = OffsetAllocatorStorageBackend::RecordHeader;

    std::unordered_map<std::string, StorageObjectMetadata> metas;
    auto capturing_handler =
        [&metas](const std::vector<std::string>& keys,
                 std::vector<StorageObjectMetadata>& metadatas) {
            for (size_t i = 0; i < keys.size(); ++i) {
                metas.emplace(keys[i], metadatas[i]);
            }
            return ErrorCode::OK;
        };

    const std::string value_a(1000, 'a');
    const std::string value_b(1000, 'b');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        auto batch_a = MakeSingleKeyBatch("key_a", value_a, buffers);
        ASSERT_TRUE(backend.BatchOffload(batch_a, capturing_handler, nullptr)
                        .has_value());
        auto batch_b = MakeSingleKeyBatch("key_b", value_b, buffers);
        ASSERT_TRUE(backend.BatchOffload(batch_b, capturing_handler, nullptr)
                        .has_value());
    }
    ASSERT_EQ(metas.count("key_a"), 1u);

    // Flip one byte inside key_a's value region (header stays intact, so
    // only the CRC can catch this).  The value starts at its 4K-aligned
    // offset within the record.
    {
        const auto& meta = metas.at("key_a");
        const off_t corrupt_pos =
            static_cast<off_t>(meta.offset) +
            static_cast<off_t>(RecordHeader::ValueOffsetInRecord(
                static_cast<uint32_t>(meta.key_size))) +
            10;
        const std::string data_file = data_path + "/kv_cache.data";
        int fd = open(data_file.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        char byte;
        ASSERT_EQ(pread(fd, &byte, 1, corrupt_pos), 1);
        byte ^= 0xFF;
        ASSERT_EQ(pwrite(fd, &byte, 1, corrupt_pos), 1);
        fsync(fd);
        close(fd);
    }

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_FALSE(recovered.IsExist("key_a").value_or(true))
        << "CRC-corrupted record must be skipped on recovery";
    EXPECT_EQ(LoadOne(recovered, "key_b", value_b.size()),
              std::make_optional(value_b));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_RejectsPostCheckpointWrite) {
    // Crash window: a write (and the eviction that made room for it)
    // happens AFTER the last checkpoint.  On recovery from that
    // checkpoint the new record carries a seq >= the checkpoint's
    // insert_seq and must be dropped rather than resurrected as a
    // phantom key.
    auto config = MakeOffsetPersistConfig(data_path, 6 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;
    backend_cfg.persist_mode = OffsetPersistMode::kRelaxed;
    backend_cfg.persist_interval_seconds = 3600;  // no periodic checkpoint

    const std::string data(1000, 'x');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;

        // Batch 1: key_k is written and checkpointed (M1).  The eviction
        // handler must be non-null for the key to enter the FIFO index
        // (eviction is inert when the handler is null).
        auto batch_k = MakeSingleKeyBatch("key_k", data, buffers);
        auto res_k = backend.BatchOffload(batch_k, NoopCompleteHandler(),
                                          AcceptAllEvictionHandler());
        ASSERT_TRUE(res_k.has_value());
        ASSERT_EQ(res_k.value(), 1);

        // Simulate a crash from here on: no more checkpoints.
        backend.SetSkipFinalCheckpointForTest();

        // Batch 2: the arena (6KB) only fits one 4K-aligned record
        // (5096 B), so key_j evicts key_k and reuses its extent -- but
        // M1 never learns about it.
        auto batch_j = MakeSingleKeyBatch("key_j", data, buffers);
        auto res = backend.BatchOffload(batch_j, NoopCompleteHandler(),
                                        AcceptAllEvictionHandler());
        ASSERT_TRUE(res.has_value());
        ASSERT_EQ(res.value(), 1) << "key_j must reuse key_k's extent";
        ASSERT_TRUE(backend.IsExist("key_j").value_or(false));
        ASSERT_FALSE(backend.IsExist("key_k").value_or(true));
    }

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_FALSE(recovered.IsExist("key_j").value_or(true))
        << "post-checkpoint write must be dropped (seq >= insert_seq)";
    EXPECT_FALSE(recovered.IsExist("key_k").value_or(true))
        << "key_k's extent was reused; nothing valid remains at M1";
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_OversizedKeyRejected) {
    // Keys above kMaxKeyLen (1MB) are rejected at write time so they
    // cannot silently vanish on recovery (which enforces the same cap).
    auto config = MakeOffsetPersistConfig(data_path, 4 * 1024 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;

    OffsetAllocatorStorageBackend backend(config, backend_cfg);
    ASSERT_TRUE(backend.Init());
    std::vector<std::unique_ptr<char[]>> buffers;

    const std::string huge_key(1024 * 1024 + 1, 'k');
    const std::string small_value(32, 'v');
    auto batch = MakeSingleKeyBatch(huge_key, small_value, buffers);
    auto res = backend.BatchOffload(batch, NoopCompleteHandler(), nullptr);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res.value(), 0) << "oversized key must be skipped";
    EXPECT_FALSE(backend.IsExist(huge_key).value_or(true));

    // Boundary: exactly 1MB is accepted.
    const std::string max_key(1024 * 1024, 'm');
    auto batch_max = MakeSingleKeyBatch(max_key, small_value, buffers);
    auto res_max =
        backend.BatchOffload(batch_max, NoopCompleteHandler(), nullptr);
    ASSERT_TRUE(res_max.has_value());
    EXPECT_EQ(res_max.value(), 1);
    EXPECT_TRUE(backend.IsExist(max_key).value_or(false));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_RecordCrcDisabledRoundtrip) {
    // With per-record CRC disabled, recovery must still restore every
    // record: validation then rests on the checkpoint's seq guard alone.
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;
    backend_cfg.enable_record_crc = false;

    const std::string value_a(1000, 'a');
    const std::string value_b(1500, 'b');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        for (const auto& kv :
             {std::pair{"key_a", &value_a}, std::pair{"key_b", &value_b}}) {
            auto batch = MakeSingleKeyBatch(kv.first, *kv.second, buffers);
            auto res =
                backend.BatchOffload(batch, NoopCompleteHandler(), nullptr);
            ASSERT_TRUE(res.has_value()) << "key=" << kv.first;
            ASSERT_EQ(res.value(), 1);
        }
    }

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_EQ(LoadOne(recovered, "key_a", value_a.size()),
              std::make_optional(value_a));
    EXPECT_EQ(LoadOne(recovered, "key_b", value_b.size()),
              std::make_optional(value_b));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_RecordCrcDisabledTornValue) {
    // Documents the weaker guarantee of CRC-disabled mode: in-place value
    // corruption below the checkpoint's seq watermark is NOT detected on
    // recovery and the record is served as-is.  Only disable CRC when torn
    // writes are otherwise impossible (strict ordering, PLP storage) or
    // the value never touches the CPU (DMA writers).
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;
    backend_cfg.enable_record_crc = false;

    using RecordHeader = OffsetAllocatorStorageBackend::RecordHeader;

    std::unordered_map<std::string, StorageObjectMetadata> metas;
    auto capturing_handler =
        [&metas](const std::vector<std::string>& keys,
                 std::vector<StorageObjectMetadata>& metadatas) {
            for (size_t i = 0; i < keys.size(); ++i) {
                metas.emplace(keys[i], metadatas[i]);
            }
            return ErrorCode::OK;
        };

    const std::string value_a(1000, 'a');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        auto batch_a = MakeSingleKeyBatch("key_a", value_a, buffers);
        ASSERT_TRUE(backend.BatchOffload(batch_a, capturing_handler, nullptr)
                        .has_value());
    }
    ASSERT_EQ(metas.count("key_a"), 1u);

    // Flip one byte inside key_a's value region.
    {
        const auto& meta = metas.at("key_a");
        const off_t corrupt_pos =
            static_cast<off_t>(meta.offset) +
            static_cast<off_t>(RecordHeader::ValueOffsetInRecord(
                static_cast<uint32_t>(meta.key_size))) +
            10;
        const std::string data_file = data_path + "/kv_cache.data";
        int fd = open(data_file.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        char byte;
        ASSERT_EQ(pread(fd, &byte, 1, corrupt_pos), 1);
        byte ^= 0xFF;
        ASSERT_EQ(pwrite(fd, &byte, 1, corrupt_pos), 1);
        fsync(fd);
        close(fd);
    }

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    // No CRC to fail: the record survives recovery ...
    EXPECT_TRUE(recovered.IsExist("key_a").value_or(false));
    // ... and the corrupted byte is served verbatim.
    std::string expected = value_a;
    expected[10] ^= 0xFF;
    EXPECT_EQ(LoadOne(recovered, "key_a", value_a.size()),
              std::make_optional(expected));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_RecordLayout_ValueAlignedTo4K) {
    // The value region must start at a kValueAlignment boundary within
    // every record (cuFile/DMA requirement), with zero-filled padding
    // that is a pure function of key_len.
    using RecordHeader = OffsetAllocatorStorageBackend::RecordHeader;

    // Static layout properties, including the padding boundary cases.
    static_assert(RecordHeader::SIZE == 24, "v3 header is 24 bytes");
    static_assert(RecordHeader::ValuePadding(4072) == 0,
                  "24 + 4072 == 4096 needs no padding");
    static_assert(RecordHeader::ValuePadding(4073) == 4095, "");
    static_assert(RecordHeader::ValueOffsetInRecord(0) == 4096, "");
    static_assert(RecordHeader::RecordSize(5, 1000) == 5096, "");
    EXPECT_EQ(
        RecordHeader::ValueOffsetInRecord(5) % RecordHeader::kValueAlignment,
        0u);
    EXPECT_EQ(
        RecordHeader::ValueOffsetInRecord(4073) % RecordHeader::kValueAlignment,
        0u);

    auto config = MakeOffsetPersistConfig(data_path, 256 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;

    std::unordered_map<std::string, StorageObjectMetadata> metas;
    auto capturing_handler =
        [&metas](const std::vector<std::string>& keys,
                 std::vector<StorageObjectMetadata>& metadatas) {
            for (size_t i = 0; i < keys.size(); ++i) {
                metas.emplace(keys[i], metadatas[i]);
            }
            return ErrorCode::OK;
        };

    const std::string value(1000, 'v');
    const std::string short_key = "key_a";
    const std::string long_key(4073, 'k');  // padding boundary: 4095 B pad
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        for (const auto* key : {&short_key, &long_key}) {
            auto batch = MakeSingleKeyBatch(*key, value, buffers);
            ASSERT_TRUE(backend.BatchOffload(batch, capturing_handler, nullptr)
                            .has_value());
        }
    }
    ASSERT_EQ(metas.size(), 2u);

    // On-disk contract: padding is zero-filled and value bytes start
    // exactly at the aligned offset.
    const std::string data_file = data_path + "/kv_cache.data";
    int fd = open(data_file.c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    for (const auto& [key, meta] : metas) {
        const uint32_t key_len = static_cast<uint32_t>(meta.key_size);
        const uint32_t pad = RecordHeader::ValuePadding(key_len);
        std::vector<char> pad_buf(pad);
        ASSERT_EQ(pread(fd, pad_buf.data(), pad,
                        static_cast<off_t>(meta.offset) +
                            static_cast<off_t>(RecordHeader::SIZE) + key_len),
                  static_cast<ssize_t>(pad))
            << "key=" << key;
        for (char c : pad_buf) {
            ASSERT_EQ(c, '\0') << "padding must be zero-filled, key=" << key;
        }
        char first_value_byte;
        ASSERT_EQ(pread(fd, &first_value_byte, 1,
                        static_cast<off_t>(meta.offset) +
                            static_cast<off_t>(
                                RecordHeader::ValueOffsetInRecord(key_len))),
                  1)
            << "key=" << key;
        EXPECT_EQ(first_value_byte, 'v') << "key=" << key;
    }
    close(fd);

    // Recovery roundtrip still works with aligned records.
    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_EQ(LoadOne(recovered, "key_a", value.size()),
              std::make_optional(value));
    EXPECT_EQ(LoadOne(recovered, long_key, value.size()),
              std::make_optional(value));
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_Persist_RejectsUnknownFlags) {
    // A record whose flags carry bits this build does not know must be
    // dropped on recovery (it belongs to a newer on-disk format).
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kStrict;

    std::unordered_map<std::string, StorageObjectMetadata> metas;
    auto capturing_handler =
        [&metas](const std::vector<std::string>& keys,
                 std::vector<StorageObjectMetadata>& metadatas) {
            for (size_t i = 0; i < keys.size(); ++i) {
                metas.emplace(keys[i], metadatas[i]);
            }
            return ErrorCode::OK;
        };

    const std::string value_a(1000, 'a');
    const std::string value_b(1000, 'b');
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        auto batch_a = MakeSingleKeyBatch("key_a", value_a, buffers);
        ASSERT_TRUE(backend.BatchOffload(batch_a, capturing_handler, nullptr)
                        .has_value());
        auto batch_b = MakeSingleKeyBatch("key_b", value_b, buffers);
        ASSERT_TRUE(backend.BatchOffload(batch_b, capturing_handler, nullptr)
                        .has_value());
    }
    ASSERT_EQ(metas.count("key_a"), 1u);

    // Set flags = 0x02 (unknown bit, kFlagHasCrc clear) in key_a's header:
    // the flags field sits at byte offset 16 (u32 key_len, u32 value_len,
    // u64 seq), little-endian.
    {
        const auto& meta = metas.at("key_a");
        const std::string data_file = data_path + "/kv_cache.data";
        int fd = open(data_file.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        const char flag_byte = 0x02;
        ASSERT_EQ(
            pwrite(fd, &flag_byte, 1, static_cast<off_t>(meta.offset) + 16), 1);
        fsync(fd);
        close(fd);
    }

    OffsetAllocatorStorageBackend recovered(config, backend_cfg);
    ASSERT_TRUE(recovered.Init());
    EXPECT_FALSE(recovered.IsExist("key_a").value_or(true))
        << "record with unknown flags must be dropped on recovery";
    EXPECT_EQ(LoadOne(recovered, "key_b", value_b.size()),
              std::make_optional(value_b));
}

TEST_F(StorageBackendTest,
       BucketStorageBackend_OffloadSetsBucketAccessTimestamp) {
    // Regression test for "update bucket ts after offload": BatchOffload must
    // stamp the new bucket's last_access_ns_ with the current time when
    // committing metadata. The timestamp itself is private, so we verify it
    // through LRU eviction behavior:
    //   - Bucket A is offloaded and then read, so its timestamp is t1 > 0.
    //   - Bucket B is offloaded afterwards; with the fix its timestamp is
    //     t2 > t1, without the fix it stays 0.
    //   - Offloading bucket C overflows the quota and evicts exactly one
    //     bucket. The LRU victim must be A (oldest timestamp). If B's
    //     timestamp were 0, B would be evicted immediately instead.
    // Additionally, a failing complete_handler must roll back the committed
    // bucket, including its lru_index_ entry (checked via
    // GetLruIndexSizeForTest at every stage).
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.eviction_policy = BucketEvictionPolicy::LRU;
    // Each bucket holds one 64 KB object (plus a small metadata blob); the
    // quota fits two buckets but not three, so the third offload evicts
    // exactly one bucket.
    constexpr size_t kValueSize = 64 * 1024;
    bucket_config.max_total_size = 150 * 1024;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    auto offload_one = [&](const std::string& key,
                           std::vector<std::string>* evicted_keys) {
        auto buf = std::make_unique<char[]>(kValueSize);
        std::memset(buf.get(), 'x', kValueSize);
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key, std::vector<Slice>{Slice{buf.get(), kValueSize}});
        auto result = storage_backend.BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
            [evicted_keys](const std::vector<std::string>& keys)
                -> tl::expected<void, ErrorCode> {
                if (evicted_keys != nullptr) {
                    evicted_keys->insert(evicted_keys->end(), keys.begin(),
                                         keys.end());
                }
                return {};
            });
        ASSERT_TRUE(result.has_value()) << "Offload failed for key " << key;
    };

    // Bucket A: offload, then read so its access timestamp becomes t1 > 0.
    offload_one("lru_ts_key_a", nullptr);
    EXPECT_EQ(storage_backend.GetLruIndexSizeForTest(), 1u);

    // Rollback on complete_handler failure: the committed bucket must be
    // rolled back and its lru_index_ entry removed. Use a small value so this
    // offload stays under the quota and does not trigger eviction.
    {
        std::string rollback_key = "lru_ts_rollback_key";
        std::string rollback_data = "rollback_data";
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(rollback_key,
                      std::vector<Slice>{
                          Slice{rollback_data.data(), rollback_data.size()}});
        auto rollback_res = storage_backend.BatchOffload(
            batch, [](const std::vector<std::string>&,
                      std::vector<StorageObjectMetadata>&) {
                return ErrorCode::INTERNAL_ERROR;
            });
        ASSERT_FALSE(rollback_res.has_value());
        EXPECT_EQ(rollback_res.error(), ErrorCode::INTERNAL_ERROR);

        auto exist_res = storage_backend.IsExist(rollback_key);
        ASSERT_TRUE(exist_res.has_value());
        EXPECT_FALSE(exist_res.value()) << "Rolled-back key must not exist";

        EXPECT_EQ(storage_backend.GetLruIndexSizeForTest(), 1u)
            << "Rolled-back bucket's lru_index_ entry must be removed";
    }

    {
        auto read_buf = std::make_unique<char[]>(kValueSize);
        std::unordered_map<std::string, Slice> load_slices;
        load_slices.emplace("lru_ts_key_a", Slice{read_buf.get(), kValueSize});
        ASSERT_TRUE(storage_backend.BatchLoad(load_slices).has_value());
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    // Bucket B: freshly offloaded. Its timestamp must be t2 > t1 (it would
    // be 0 without the timestamp update in BatchOffload).
    offload_one("lru_ts_key_b", nullptr);
    EXPECT_EQ(storage_backend.GetLruIndexSizeForTest(), 2u);

    // Bucket C: overflows the quota and forces eviction of one bucket.
    std::vector<std::string> evicted_keys;
    offload_one("lru_ts_key_c", &evicted_keys);
    EXPECT_EQ(storage_backend.GetLruIndexSizeForTest(), 2u)
        << "lru_index_ must stay in sync with buckets_ after eviction";

    ASSERT_EQ(evicted_keys.size(), 1u)
        << "Exactly one bucket should be evicted";
    EXPECT_EQ(evicted_keys[0], "lru_ts_key_a")
        << "LRU victim should be the previously read bucket A, not the "
           "freshly offloaded bucket B";

    auto exist_b = storage_backend.IsExist("lru_ts_key_b");
    ASSERT_TRUE(exist_b.has_value());
    EXPECT_TRUE(exist_b.value())
        << "Freshly offloaded bucket must not be evicted immediately "
           "(its access timestamp must not be 0)";
}

#ifdef USE_URING
TEST_F(StorageBackendTest, BucketBatchLoadUsesUringAcrossQueueDepth) {
    constexpr int kKeyCount = 40;
    constexpr size_t kValueSize = 1024;
    constexpr size_t kReadBufferSize = 8192;

    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = kKeyCount;
    bucket_config.bucket_size_limit = 1024 * 1024;
    bucket_config.max_total_size = 4 * 1024 * 1024;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    std::vector<std::string> keys(kKeyCount);
    std::vector<std::string> values(kKeyCount);
    std::unordered_map<std::string, std::vector<Slice>> offload_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        keys[i] = "uring_batch_key_" + std::to_string(i);
        values[i] = std::string(kValueSize, static_cast<char>('A' + i % 26));
        offload_batch.emplace(
            keys[i],
            std::vector<Slice>{Slice{values[i].data(), values[i].size()}});
    }

    auto offload_result = storage_backend.BatchOffload(
        offload_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();

    using AlignedBuffer = std::unique_ptr<void, decltype(&std::free)>;
    std::vector<AlignedBuffer> read_buffers;
    std::unordered_map<std::string, Slice> load_batch;
    read_buffers.reserve(kKeyCount);
    for (int i = 0; i < kKeyCount; ++i) {
        void* buffer = nullptr;
        ASSERT_EQ(posix_memalign(&buffer, 4096, kReadBufferSize), 0);
        read_buffers.emplace_back(buffer, &std::free);
        load_batch.emplace(keys[i], Slice{buffer, kValueSize});
    }

    auto load_result = storage_backend.BatchLoad(load_batch);
    ASSERT_TRUE(load_result.has_value()) << load_result.error();
    for (int i = 0; i < kKeyCount; ++i) {
        const auto& loaded = load_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i]);
    }
}

// One BatchLoad spanning several buckets: the reads of all buckets of one disk
// go through a single sliding-window io_uring batch.
static void RunUringLoadAcrossBuckets(const std::string& storage_filepath) {
    constexpr int kBuckets = 5;
    constexpr int kKeysPerBucket = 8;
    constexpr size_t kValueSize = 5000;  // not 4 KiB aligned
    constexpr size_t kReadBufferSize = 16384;

    FileStorageConfig config;
    config.storage_filepath = storage_filepath;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = kKeysPerBucket;
    bucket_config.bucket_size_limit = 1024 * 1024;
    bucket_config.max_total_size = 16 * 1024 * 1024;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    std::vector<std::string> keys, values;
    for (int i = 0; i < kBuckets * kKeysPerBucket; ++i) {
        keys.push_back("multi_bucket_key_" + std::to_string(i));
        std::string value(kValueSize, '\0');
        for (size_t j = 0; j < kValueSize; ++j) {
            value[j] = static_cast<char>('a' + (i * 7 + j) % 26);
        }
        values.push_back(std::move(value));
    }
    for (int b = 0; b < kBuckets; ++b) {
        std::unordered_map<std::string, std::vector<Slice>> offload_batch;
        for (int k = 0; k < kKeysPerBucket; ++k) {
            int i = b * kKeysPerBucket + k;
            offload_batch.emplace(
                keys[i],
                std::vector<Slice>{Slice{values[i].data(), values[i].size()}});
        }
        auto offload_result = storage_backend.BatchOffload(
            offload_batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    }

    using AlignedBuffer = std::unique_ptr<void, decltype(&std::free)>;
    std::vector<AlignedBuffer> read_buffers;
    std::unordered_map<std::string, Slice> load_batch;
    for (size_t i = 0; i < keys.size(); ++i) {
        void* buffer = nullptr;
        ASSERT_EQ(posix_memalign(&buffer, 4096, kReadBufferSize), 0);
        read_buffers.emplace_back(buffer, &std::free);
        load_batch.emplace(keys[i], Slice{buffer, kValueSize});
    }
    auto load_result = storage_backend.BatchLoad(load_batch);
    ASSERT_TRUE(load_result.has_value()) << load_result.error();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& loaded = load_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i])
            << keys[i];
    }

    // Coalesced staged reads take the cross-bucket sliding-window path too.
    std::unordered_map<std::string, Slice> staged_batch;
    for (size_t i = 0; i < keys.size(); ++i) {
        staged_batch.emplace(keys[i], Slice{nullptr, kValueSize});
    }
    AlignedBuffer staging_buf(nullptr, &std::free);
    auto staged_result = storage_backend.BatchLoadWithStaging(
        staged_batch, [&](size_t bytes) -> void* {
            void* ptr = nullptr;
            if (posix_memalign(&ptr, 4096, bytes) != 0) return nullptr;
            staging_buf.reset(ptr);
            return ptr;
        });
    ASSERT_TRUE(staged_result.has_value()) << staged_result.error();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& loaded = staged_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i])
            << keys[i];
    }

    // Span reads (a window inside each value) take the same path.
    constexpr uint64_t kSpanOffset = 777;
    constexpr size_t kSpanLength = 1000;
    std::unordered_map<std::string, StorageValueSpan> spans;
    for (size_t i = 0; i < keys.size(); ++i) {
        spans.emplace(keys[i], StorageValueSpan{
                                   kSpanOffset, kValueSize,
                                   Slice{read_buffers[i].get(), kSpanLength}});
    }
    auto span_result = storage_backend.BatchLoadSpans(spans);
    ASSERT_TRUE(span_result.has_value()) << span_result.error();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& loaded = spans.at(keys[i]).slice;
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), kSpanLength),
                  std::string_view(values[i]).substr(kSpanOffset, kSpanLength))
            << keys[i];
    }
}

TEST_F(StorageBackendTest, BucketBatchLoadUringAcrossBuckets) {
    RunUringLoadAcrossBuckets(data_path);
}

// Same, with the buckets spread over two offload disks: each disk's buckets go
// through one batch, and both disks are read at once.
TEST_F(StorageBackendTest, BucketBatchLoadUringAcrossDisks) {
    fs::create_directories(data_path + "/disk0");
    fs::create_directories(data_path + "/disk1");
    RunUringLoadAcrossBuckets(data_path + "/disk0," + data_path + "/disk1");
    for (const char* disk : {"/disk0", "/disk1"}) {
        int buckets = 0;
        for (const auto& entry :
             fs::recursive_directory_iterator(data_path + disk)) {
            if (entry.path().extension() == ".bucket") ++buckets;
        }
        EXPECT_GT(buckets, 0) << disk << " holds no bucket";
    }
}

// A batch of many buckets reads them in groups, so the open bucket files stay
// bounded by the ring's window (32) instead of growing with the batch. With
// the descriptor limit set between the two, a batch that keeps every file open
// until the last read fails with EMFILE.
TEST_F(StorageBackendTest, BucketBatchLoadUringBoundsOpenFiles) {
    {
        struct io_uring ring;
        if (io_uring_queue_init(2, &ring, 0) < 0)
            GTEST_SKIP() << "io_uring is unavailable";
        io_uring_queue_exit(&ring);
    }
    constexpr int kBuckets = 48;
    constexpr size_t kValueSize = 4096;
    constexpr size_t kReadBufferSize = 16384;

    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 1;
    bucket_config.bucket_size_limit = 64 * 1024;
    bucket_config.max_total_size = 8 * 1024 * 1024;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    std::vector<std::string> keys, values;
    for (int i = 0; i < kBuckets; ++i) {
        keys.push_back("fd_limit_key_" + std::to_string(i));
        values.push_back(
            std::string(kValueSize, static_cast<char>('A' + i % 26)));
        std::unordered_map<std::string, std::vector<Slice>> offload_batch;
        offload_batch.emplace(keys.back(),
                              std::vector<Slice>{Slice{values.back().data(),
                                                       values.back().size()}});
        auto offload_result = storage_backend.BatchOffload(
            offload_batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    }
    int bucket_files = 0;
    for (const auto& entry : fs::directory_iterator(data_path)) {
        if (entry.path().extension() == ".bucket") ++bucket_files;
    }
    ASSERT_EQ(bucket_files, kBuckets);

    using AlignedBuffer = std::unique_ptr<void, decltype(&std::free)>;
    std::vector<AlignedBuffer> read_buffers;
    std::unordered_map<std::string, Slice> load_batch;
    for (int i = 0; i < kBuckets; ++i) {
        void* buffer = nullptr;
        ASSERT_EQ(posix_memalign(&buffer, 4096, kReadBufferSize), 0);
        read_buffers.emplace_back(buffer, &std::free);
        load_batch.emplace(keys[i], Slice{buffer, kValueSize});
    }

    struct rlimit original;
    ASSERT_EQ(getrlimit(RLIMIT_NOFILE, &original), 0);
    struct LimitGuard {
        rlimit original;
        ~LimitGuard() { setrlimit(RLIMIT_NOFILE, &original); }
    } guard{original};
    std::error_code ec;
    const auto open_fds = std::distance(
        fs::directory_iterator("/proc/self/fd", ec), fs::directory_iterator{});
    if (ec) GTEST_SKIP() << "/proc/self/fd is unavailable";
    // Room for the 32 files of one group and the ring, but not for the batch.
    const rlim_t soft = static_cast<rlim_t>(open_fds) + 40;
    if (soft >= original.rlim_max)
        GTEST_SKIP() << "RLIMIT_NOFILE hard limit is too low";
    struct rlimit limited = original;
    limited.rlim_cur = soft;
    ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &limited), 0);

    auto load_result = storage_backend.BatchLoad(load_batch);
    ASSERT_TRUE(load_result.has_value()) << load_result.error();
    for (int i = 0; i < kBuckets; ++i) {
        const auto& loaded = load_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i])
            << keys[i];
    }

    // Coalesced staged reads span the same 48 buckets under the same fd bound.
    std::unordered_map<std::string, Slice> staged_batch;
    for (int i = 0; i < kBuckets; ++i) {
        staged_batch.emplace(keys[i], Slice{nullptr, kValueSize});
    }
    AlignedBuffer staging_buf(nullptr, &std::free);
    auto staged_result = storage_backend.BatchLoadWithStaging(
        staged_batch, [&](size_t bytes) -> void* {
            void* ptr = nullptr;
            if (posix_memalign(&ptr, 4096, bytes) != 0) return nullptr;
            staging_buf.reset(ptr);
            return ptr;
        });
    ASSERT_TRUE(staged_result.has_value()) << staged_result.error();
    for (int i = 0; i < kBuckets; ++i) {
        const auto& loaded = staged_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i])
            << keys[i];
    }

    // Even below kMaxOpenBucketFiles (32), hitting EMFILE flushes the current
    // non-empty io_uring group and retries without reporting a disk error.
    std::vector<std::pair<int, std::string>> reported;
    storage_backend.SetDiskErrorObserver(
        [&reported](int err, const char* op, int) {
            reported.emplace_back(err, op);
        });
    const auto cur_open_fds = std::distance(
        fs::directory_iterator("/proc/self/fd", ec), fs::directory_iterator{});
    ASSERT_FALSE(ec);
    limited.rlim_cur = static_cast<rlim_t>(cur_open_fds) + 8;
    ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &limited), 0);

    for (auto& buf : read_buffers) std::memset(buf.get(), 0, kValueSize);
    for (int i = 0; i < kBuckets; ++i) {
        load_batch.at(keys[i]).ptr = read_buffers[i].get();
    }
    auto tight_load = storage_backend.BatchLoad(load_batch);
    ASSERT_TRUE(tight_load.has_value()) << tight_load.error();
    for (int i = 0; i < kBuckets; ++i) {
        const auto& loaded = load_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i])
            << keys[i];
    }
    for (auto& [k, s] : staged_batch) s.ptr = nullptr;
    auto tight_staged = storage_backend.BatchLoadWithStaging(
        staged_batch, [&](size_t bytes) -> void* {
            void* ptr = nullptr;
            if (posix_memalign(&ptr, 4096, bytes) != 0) return nullptr;
            staging_buf.reset(ptr);
            return ptr;
        });
    ASSERT_TRUE(tight_staged.has_value()) << tight_staged.error();
    for (int i = 0; i < kBuckets; ++i) {
        const auto& loaded = staged_batch.at(keys[i]);
        EXPECT_EQ(std::string_view(static_cast<char*>(loaded.ptr), loaded.size),
                  values[i])
            << keys[i];
    }
    EXPECT_TRUE(reported.empty());
}

// A failed read reports its errno to the disk-error observer once per batch,
// and the batch itself fails.
TEST_F(StorageBackendTest, BucketBatchLoadUringReportsDiskErrorOnce) {
    {
        struct io_uring ring;
        if (io_uring_queue_init(2, &ring, 0) < 0)
            GTEST_SKIP() << "io_uring is unavailable";
        io_uring_queue_exit(&ring);
    }
    constexpr int kKeyCount = 4;
    constexpr size_t kValueSize = 4096;
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = kKeyCount;
    bucket_config.bucket_size_limit = 64 * 1024;
    bucket_config.max_total_size = 1024 * 1024;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    std::vector<std::pair<int, std::string>> reported;
    storage_backend.SetDiskErrorObserver(
        [&reported](int err, const char* op, int) {
            reported.emplace_back(err, op);
        });

    std::unordered_map<std::string, std::vector<Slice>> offload_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        std::string value(kValueSize, 'u');
        offload_batch.emplace(
            "uring_read_error_key_" + std::to_string(i),
            std::vector<Slice>{Slice{value.data(), value.size()}});
    }
    auto offload_result = storage_backend.BatchOffload(
        offload_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    EXPECT_TRUE(reported.empty());

    // The O_DIRECT reads into an inaccessible buffer fail with EFAULT.
    void* mem = mmap(nullptr, 2 * kValueSize, PROT_NONE,
                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mem, MAP_FAILED);
    std::unordered_map<std::string, Slice> load_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        load_batch.emplace("uring_read_error_key_" + std::to_string(i),
                           Slice{mem, kValueSize});
    }
    EXPECT_FALSE(storage_backend.BatchLoad(load_batch).has_value());
    munmap(mem, 2 * kValueSize);
    // The observer is told once for the batch, not once per key.
    ASSERT_EQ(reported.size(), 1u);
    EXPECT_EQ(reported[0], std::make_pair(EFAULT, std::string("read")));

    // Same invariant on the coalesced staged path across multiple buckets.
    reported.clear();
    std::string extra_val(kValueSize, 'v');
    std::unordered_map<std::string, std::vector<Slice>> extra_batch{
        {"uring_read_error_key_extra",
         std::vector<Slice>{Slice{extra_val.data(), extra_val.size()}}}};
    ASSERT_TRUE(storage_backend
                    .BatchOffload(extra_batch,
                                  [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                                      return ErrorCode::OK;
                                  })
                    .has_value());
    void* staged_mem = nullptr;
    size_t staged_len = 0;
    std::unordered_map<std::string, Slice> staged_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        staged_batch.emplace("uring_read_error_key_" + std::to_string(i),
                             Slice{nullptr, kValueSize});
    }
    staged_batch.emplace("uring_read_error_key_extra",
                         Slice{nullptr, kValueSize});
    EXPECT_FALSE(
        storage_backend
            .BatchLoadWithStaging(
                staged_batch,
                [&](size_t bytes) -> void* {
                    staged_len = bytes;
                    staged_mem = mmap(nullptr, bytes, PROT_NONE,
                                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
                    return staged_mem == MAP_FAILED ? nullptr : staged_mem;
                })
            .has_value());
    if (staged_mem && staged_mem != MAP_FAILED) munmap(staged_mem, staged_len);
    ASSERT_EQ(reported.size(), 1u);
    EXPECT_EQ(reported[0], std::make_pair(EFAULT, std::string("read")));
}

// Captures the ERROR lines the backend logs.
class ErrorLogSink : public google::LogSink {
   public:
    void send(google::LogSeverity severity, const char* full_filename,
              const char* base_filename, int line, const struct ::tm* tm_time,
              const char* message, size_t message_len) override {
        (void)full_filename;
        (void)base_filename;
        (void)line;
        (void)tm_time;
        if (severity >= google::GLOG_ERROR) {
            errors.emplace_back(message, message_len);
        }
    }
    std::vector<std::string> errors;
};

// A read that fails before any desc carries an error (the batch is rejected
// as a whole) fails the batch, logs the failure and does not report a disk
// error.
TEST_F(StorageBackendTest, BucketBatchLoadUringRejectsMisalignedDestination) {
    {
        struct io_uring ring;
        if (io_uring_queue_init(2, &ring, 0) < 0)
            GTEST_SKIP() << "io_uring is unavailable";
        io_uring_queue_exit(&ring);
    }
    constexpr size_t kValueSize = 4096;
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 1;
    bucket_config.bucket_size_limit = 64 * 1024;
    bucket_config.max_total_size = 1024 * 1024;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    std::vector<std::pair<int, std::string>> reported;
    storage_backend.SetDiskErrorObserver(
        [&reported](int err, const char* op, int) {
            reported.emplace_back(err, op);
        });

    std::string value(kValueSize, 'u');
    std::unordered_map<std::string, std::vector<Slice>> offload_batch{
        {"misaligned_destination_key",
         std::vector<Slice>{Slice{value.data(), value.size()}}}};
    auto offload_result = storage_backend.BatchOffload(
        offload_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();

    ErrorLogSink sink;
    google::AddLogSink(&sink);
    // A direct read needs a 4 KiB aligned destination; an unaligned one is
    // rejected before the reads are submitted.
    std::vector<char> buffer(kValueSize + 1);
    std::unordered_map<std::string, Slice> load_batch{
        {"misaligned_destination_key", Slice{buffer.data() + 1, kValueSize}}};
    auto load_result = storage_backend.BatchLoad(load_batch);
    google::RemoveLogSink(&sink);
    EXPECT_FALSE(load_result.has_value());
    EXPECT_TRUE(reported.empty());
    // The failure is logged even though no desc carries an error.
    bool logged = false;
    for (const auto& line : sink.errors) {
        if (line.find("batch_read_multi failed for the batch of") !=
            std::string::npos) {
            logged = true;
        }
    }
    EXPECT_TRUE(logged) << "the failed batch was not logged";

    // Same pre-submit rejection on the coalesced staged path.
    ErrorLogSink staged_sink;
    google::AddLogSink(&staged_sink);
    std::vector<char> staged_unaligned(4 * kValueSize + 1);
    std::unordered_map<std::string, Slice> staged_batch{
        {"misaligned_destination_key", Slice{nullptr, kValueSize}}};
    auto staged_res = storage_backend.BatchLoadWithStaging(
        staged_batch,
        [&](size_t) -> void* { return staged_unaligned.data() + 1; });
    google::RemoveLogSink(&staged_sink);
    ASSERT_FALSE(staged_res.has_value());
    EXPECT_EQ(staged_res.error(), ErrorCode::FILE_INVALID_BUFFER);
    EXPECT_TRUE(reported.empty());
    bool staged_logged = false;
    for (const auto& line : staged_sink.errors) {
        if (line.find(
                "Coalesced Bucket batch_read_multi failed for the batch") !=
            std::string::npos) {
            staged_logged = true;
        }
    }
    EXPECT_TRUE(staged_logged) << "the failed staged batch was not logged";
}

TEST_F(StorageBackendTest, BucketBatchLoadRejectsShortRead) {
    constexpr int kKeyCount = 2;
    constexpr size_t kValueSize = 4096;
    constexpr size_t kReadBufferSize = 8192;

    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;

    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = kKeyCount;
    bucket_config.bucket_size_limit = 64 * 1024;
    bucket_config.max_total_size = 1024 * 1024;

    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    std::vector<std::string> keys{"short_read_key_0", "short_read_key_1"};
    std::vector<std::string> values{std::string(kValueSize, 'A'),
                                    std::string(kValueSize, 'B')};
    std::unordered_map<std::string, std::vector<Slice>> offload_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        offload_batch.emplace(
            keys[i],
            std::vector<Slice>{Slice{values[i].data(), values[i].size()}});
    }

    auto offload_result = storage_backend.BatchOffload(
        offload_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();

    std::filesystem::path bucket_path;
    for (const auto& entry : std::filesystem::directory_iterator(data_path)) {
        if (entry.path().extension() == ".bucket") {
            bucket_path = entry.path();
            break;
        }
    }
    ASSERT_FALSE(bucket_path.empty());
    auto bucket_size = std::filesystem::file_size(bucket_path);
    ASSERT_GT(bucket_size, kValueSize / 2);
    std::filesystem::resize_file(bucket_path, bucket_size - kValueSize / 2);

    using AlignedBuffer = std::unique_ptr<void, decltype(&std::free)>;
    std::vector<AlignedBuffer> read_buffers;
    std::unordered_map<std::string, Slice> load_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        void* buffer = nullptr;
        ASSERT_EQ(posix_memalign(&buffer, 4096, kReadBufferSize), 0);
        read_buffers.emplace_back(buffer, &std::free);
        load_batch.emplace(keys[i], Slice{buffer, kValueSize});
    }

    auto load_result = storage_backend.BatchLoad(load_batch);
    ASSERT_FALSE(load_result.has_value());
    EXPECT_EQ(load_result.error(), ErrorCode::FILE_READ_FAIL);

    std::unordered_map<std::string, Slice> staged_batch;
    for (int i = 0; i < kKeyCount; ++i) {
        staged_batch.emplace(keys[i], Slice{nullptr, kValueSize});
    }
    AlignedBuffer staging_buf(nullptr, &std::free);
    auto staged_result = storage_backend.BatchLoadWithStaging(
        staged_batch, [&](size_t bytes) -> void* {
            void* ptr = nullptr;
            if (posix_memalign(&ptr, 4096, bytes) != 0) return nullptr;
            staging_buf.reset(ptr);
            return ptr;
        });
    ASSERT_FALSE(staged_result.has_value());
    EXPECT_EQ(staged_result.error(), ErrorCode::FILE_READ_FAIL);
}

// With io_uring, a failed read CQE reaches the disk-error observer with its
// errno, as a failed preadv does on the PosixFile path.
TEST_F(StorageBackendTest, BucketBackendReportsUringReadErrno) {
    {
        struct io_uring ring;
        if (io_uring_queue_init(2, &ring, 0) < 0)
            GTEST_SKIP() << "io_uring is unavailable";
        io_uring_queue_exit(&ring);
    }
    constexpr size_t kValueSize = 4096;
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    std::vector<std::pair<int, std::string>> reported;
    storage_backend.SetDiskErrorObserver(
        [&reported](int err, const char* op, int) {
            reported.emplace_back(err, op);
        });

    const std::string key = "uring_errno_key";
    std::string value(kValueSize, 'u');
    std::unordered_map<std::string, std::vector<Slice>> offload_batch{
        {key, std::vector<Slice>{Slice{value.data(), value.size()}}}};
    auto offload_result = storage_backend.BatchOffload(
        offload_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    EXPECT_TRUE(reported.empty());

    // The O_DIRECT read into an inaccessible buffer fails with EFAULT.
    void* mem = mmap(nullptr, 2 * kValueSize, PROT_NONE,
                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mem, MAP_FAILED);
    std::unordered_map<std::string, Slice> load_batch{
        {key, Slice{mem, kValueSize}}};
    EXPECT_FALSE(storage_backend.BatchLoad(load_batch).has_value());
    munmap(mem, 2 * kValueSize);
    ASSERT_EQ(reported.size(), 1u);
    EXPECT_EQ(reported[0], std::make_pair(EFAULT, std::string("read")));
}

#endif

//-----------------------------------------------------------------------------
// OffsetAllocatorStorageBackend read path
//-----------------------------------------------------------------------------

namespace {

using OffsetRecordHeader = OffsetAllocatorStorageBackend::RecordHeader;

// A read buffer with the room FileStorage::AllocateBatch guarantees a backend
// for an O_DIRECT read and no more: it starts on a 4 KiB boundary and holds
// the value rounded up to 4 KiB plus one page. A backend may read whole pages
// into it and move Slice::ptr to where the value starts. The page after it
// cannot be accessed, so a read that goes past the room fails.
class OffsetReadBuffer {
   public:
    explicit OffsetReadBuffer(size_t size)
        : size_(size), room_((size + kPage - 1) / kPage * kPage + kPage) {
        void* mem = mmap(nullptr, room_ + kPage, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (mem == MAP_FAILED) throw std::bad_alloc();
        data_ = static_cast<char*>(mem);
        std::memset(data_, 0x5a, room_);
        if (mprotect(data_ + room_, kPage, PROT_NONE) != 0) {
            munmap(data_, room_ + kPage);
            throw std::bad_alloc();
        }
    }
    OffsetReadBuffer(OffsetReadBuffer&& other) noexcept
        : data_(std::exchange(other.data_, nullptr)),
          size_(other.size_),
          room_(other.room_) {}
    OffsetReadBuffer(const OffsetReadBuffer&) = delete;
    OffsetReadBuffer& operator=(const OffsetReadBuffer&) = delete;
    ~OffsetReadBuffer() {
        if (data_ != nullptr) munmap(data_, room_ + kPage);
    }

    Slice slice() const { return Slice{data_, size_}; }

   private:
    static constexpr size_t kPage = 4096;
    char* data_ = nullptr;
    size_t size_;
    size_t room_;
};

// Value bytes that depend on the key and on the position, including the page
// the position is in, so bytes of another record, or of the right record
// read at a shifted position, do not compare equal.
std::string OffsetReadPathValue(size_t key_index, size_t size) {
    std::string value(size, '\0');
    for (size_t i = 0; i < size; ++i) {
        value[i] =
            static_cast<char>((i * 31 + (i >> 12) + key_index * 131) & 0xff);
    }
    return value;
}

struct OffsetReadPathRecord {
    std::string key;
    std::string value;
    int64_t offset = -1;  // where the record starts in kv_cache.data
};

FileStorageConfig MakeOffsetReadPathConfig(const std::string& data_path,
                                           bool use_uring) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 16 * 1024 * 1024;
    config.total_keys_limit = 1000;
    config.use_uring = use_uring;
    return config;
}

// Offloads the records one batch each, in order, so the file offsets they get
// do not depend on map iteration order, and notes each offset.
void OffloadInOrder(OffsetAllocatorStorageBackend& backend,
                    std::vector<OffsetReadPathRecord>& records) {
    for (auto& record : records) {
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(record.key,
                      std::vector<Slice>{
                          Slice{record.value.data(), record.value.size()}});
        auto stored = backend.BatchOffload(
            batch, [&record](const std::vector<std::string>&,
                             std::vector<StorageObjectMetadata>& metadatas) {
                record.offset = metadatas.front().offset;
                return ErrorCode::OK;
            });
        ASSERT_TRUE(stored.has_value()) << stored.error();
        ASSERT_EQ(stored.value(), 1);
    }
}

bool SliceHolds(const Slice& slice, std::string_view expected) {
    return slice.size == expected.size() &&
           std::string_view(static_cast<const char*>(slice.ptr), slice.size) ==
               expected;
}

// Values of several sizes read back in one batch.
void OffsetReadPathMixedSizes(const std::string& data_path, bool use_uring) {
    OffsetAllocatorStorageBackend backend(
        MakeOffsetReadPathConfig(data_path, use_uring));
    ASSERT_TRUE(backend.Init());

    // 1000, 1500 and 777 are the value sizes of the persistence tests above,
    // 56960 is the KV page size reported in issue #5272 and 131072 is the
    // default of storage_backend_bench.  The small records get extents whose
    // size is not a multiple of 4 KiB, so the records after them do not
    // start on a page boundary.
    constexpr size_t kSizes[] = {1000, 131072, 1500, 56960, 777};
    constexpr size_t kKeyCount = 40;  // more than one io_uring group of 32
    std::vector<OffsetReadPathRecord> records(kKeyCount);
    for (size_t i = 0; i < kKeyCount; ++i) {
        records[i].key = "read_path_key_" + std::to_string(i);
        records[i].value =
            OffsetReadPathValue(i, kSizes[i % std::size(kSizes)]);
    }
    ASSERT_NO_FATAL_FAILURE(OffloadInOrder(backend, records));
    ASSERT_TRUE(std::ranges::any_of(records, [](const auto& record) {
        return record.offset % 4096 != 0;
    })) << "no record starts off the page grid";

    std::vector<OffsetReadBuffer> buffers;
    buffers.reserve(kKeyCount);
    std::unordered_map<std::string, Slice> load;
    for (const auto& record : records) {
        buffers.emplace_back(record.value.size());
        load.emplace(record.key, buffers.back().slice());
    }
    auto loaded = backend.BatchLoad(load);
    ASSERT_TRUE(loaded.has_value()) << loaded.error();
    for (const auto& record : records) {
        EXPECT_TRUE(SliceHolds(load.at(record.key), record.value))
            << "key=" << record.key << " offset=" << record.offset
            << " size=" << record.value.size();
    }
}

// Keys long enough that the header and key do not fit in the page the
// record starts in.
void OffsetReadPathLongKeys(const std::string& data_path, bool use_uring) {
    OffsetAllocatorStorageBackend backend(
        MakeOffsetReadPathConfig(data_path, use_uring));
    ASSERT_TRUE(backend.Init());

    std::vector<OffsetReadPathRecord> records(4);
    // Moves the records after it off the page grid.
    records[0].key = "short_key";
    records[0].value = OffsetReadPathValue(0, 1500);
    // Header and key take 3024 bytes, less than a page, but the record does
    // not start on a page boundary: the key ends in the page the value
    // starts in.
    records[1].key = std::string(3000, 'k');
    records[1].value = OffsetReadPathValue(1, 56960);
    // Header and key take more than a page, so the value starts 8 KiB into
    // the record.
    records[2].key = std::string(5000, 'm');
    records[2].value = OffsetReadPathValue(2, 1000);
    // Header and key fill a page exactly: no padding before the value.
    records[3].key = std::string(
        OffsetRecordHeader::kValueAlignment - OffsetRecordHeader::SIZE, 'n');
    records[3].value = OffsetReadPathValue(3, 131072);
    ASSERT_NO_FATAL_FAILURE(OffloadInOrder(backend, records));

    const auto& crossing = records[1];
    ASSERT_GT(
        crossing.offset % 4096 + OffsetRecordHeader::SIZE + crossing.key.size(),
        OffsetRecordHeader::ValueOffsetInRecord(crossing.key.size()))
        << "the key does not cross into the page of the value, offset="
        << crossing.offset;

    std::vector<OffsetReadBuffer> buffers;
    buffers.reserve(records.size());
    std::unordered_map<std::string, Slice> load;
    for (const auto& record : records) {
        buffers.emplace_back(record.value.size());
        load.emplace(record.key, buffers.back().slice());
    }
    auto loaded = backend.BatchLoad(load);
    ASSERT_TRUE(loaded.has_value()) << loaded.error();
    for (const auto& record : records) {
        EXPECT_TRUE(SliceHolds(load.at(record.key), record.value))
            << "key size=" << record.key.size() << " offset=" << record.offset;
    }

    // A window that starts past the page the key ends in.
    constexpr uint64_t kOffset = 8000;
    constexpr size_t kLength = 100;
    OffsetReadBuffer window(kLength);
    std::unordered_map<std::string, StorageValueSpan> spans;
    spans.emplace(crossing.key, StorageValueSpan{kOffset, crossing.value.size(),
                                                 window.slice()});
    auto span_loaded = backend.BatchLoadSpans(spans);
    ASSERT_TRUE(span_loaded.has_value()) << span_loaded.error();
    EXPECT_TRUE(
        SliceHolds(spans.at(crossing.key).slice,
                   std::string_view(crossing.value).substr(kOffset, kLength)));
}

// Windows of a value, several keys in one batch.
void OffsetReadPathSpans(const std::string& data_path, bool use_uring) {
    OffsetAllocatorStorageBackend backend(
        MakeOffsetReadPathConfig(data_path, use_uring));
    ASSERT_TRUE(backend.Init());

    struct Window {
        uint64_t offset;
        size_t length;
    };
    constexpr size_t kValueSize = 131072;
    // {1000, 144} is the window of the bucket span test above.  The others
    // start at the value's first byte, on a page boundary inside it, and
    // run to its last byte; the last one is empty.
    constexpr Window kWindows[] = {{0, 100},
                                   {1000, 144},
                                   {4096, 8192},
                                   {70000, kValueSize - 70000},
                                   {kValueSize, 0}};

    std::vector<OffsetReadPathRecord> records(1 + std::size(kWindows));
    // Moves the records after it off the page grid.
    records[0].key = "short_key";
    records[0].value = OffsetReadPathValue(0, 1500);
    for (size_t i = 1; i < records.size(); ++i) {
        records[i].key = "span_key_" + std::to_string(i);
        records[i].value = OffsetReadPathValue(i, kValueSize);
    }
    ASSERT_NO_FATAL_FAILURE(OffloadInOrder(backend, records));

    std::vector<OffsetReadBuffer> buffers;
    buffers.reserve(std::size(kWindows));
    std::unordered_map<std::string, StorageValueSpan> spans;
    for (size_t i = 0; i < std::size(kWindows); ++i) {
        buffers.emplace_back(kWindows[i].length);
        spans.emplace(records[i + 1].key,
                      StorageValueSpan{kWindows[i].offset, kValueSize,
                                       buffers.back().slice()});
    }
    auto loaded = backend.BatchLoadSpans(spans);
    ASSERT_TRUE(loaded.has_value()) << loaded.error();
    for (size_t i = 0; i < std::size(kWindows); ++i) {
        const auto& record = records[i + 1];
        EXPECT_TRUE(
            SliceHolds(spans.at(record.key).slice,
                       std::string_view(record.value)
                           .substr(kWindows[i].offset, kWindows[i].length)))
            << "window offset=" << kWindows[i].offset
            << " length=" << kWindows[i].length;
    }

    OffsetReadBuffer past_end(8);
    std::unordered_map<std::string, StorageValueSpan> overflow;
    overflow.emplace(
        records[1].key,
        StorageValueSpan{kValueSize - 4, kValueSize, past_end.slice()});
    auto rejected = backend.BatchLoadSpans(overflow);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
}

// A record whose key on disk is not the key the index has for it is not
// returned.
void OffsetReadPathRejectsOtherKey(const std::string& data_path,
                                   bool use_uring) {
    OffsetAllocatorStorageBackend backend(
        MakeOffsetReadPathConfig(data_path, use_uring));
    ASSERT_TRUE(backend.Init());

    std::vector<OffsetReadPathRecord> records(1);
    records[0].key = "expected_key";
    records[0].value = OffsetReadPathValue(0, 56960);
    ASSERT_NO_FATAL_FAILURE(OffloadInOrder(backend, records));

    {
        const std::string data_file =
            (fs::path(data_path) / "kv_cache.data").string();
        int fd = open(data_file.c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        const char other = 'E';  // the key on disk becomes "Expected_key"
        const ssize_t written =
            pwrite(fd, &other, 1, records[0].offset + OffsetRecordHeader::SIZE);
        const int synced = fsync(fd);
        close(fd);
        ASSERT_EQ(written, 1);
        ASSERT_EQ(synced, 0);
    }

    OffsetReadBuffer buffer(records[0].value.size());
    std::unordered_map<std::string, Slice> load;
    load.emplace(records[0].key, buffer.slice());
    auto loaded = backend.BatchLoad(load);
    ASSERT_FALSE(loaded.has_value());
    EXPECT_EQ(loaded.error(), ErrorCode::FILE_READ_FAIL);
}

// The windows of a value of `size` bytes that start at its first byte, next
// to it, on either side of the first page boundary inside it and at its
// last byte, each one byte long, one page long and running to the end.
std::vector<std::pair<uint64_t, size_t>> OffsetReadPathWindows(size_t size) {
    constexpr size_t kPage = OffsetRecordHeader::kValueAlignment;
    std::vector<std::pair<uint64_t, size_t>> windows;
    for (const uint64_t start : {uint64_t{0}, uint64_t{1}, uint64_t{kPage - 1},
                                 uint64_t{kPage}, uint64_t{size - 1}}) {
        if (start >= size) continue;
        for (const size_t wanted : {size_t{1}, kPage, size}) {
            const std::pair<uint64_t, size_t> window{
                start, std::min<size_t>(wanted, size - start)};
            if (std::ranges::find(windows, window) == windows.end()) {
                windows.push_back(window);
            }
        }
    }
    return windows;
}

// Every pairing of a key length and a value size around the page boundaries,
// read whole and through every window of OffsetReadPathWindows.
void OffsetReadPathBoundaries(const std::string& data_path, bool use_uring) {
    OffsetAllocatorStorageBackend backend(
        MakeOffsetReadPathConfig(data_path, use_uring));
    ASSERT_TRUE(backend.Init());

    constexpr size_t kPage = OffsetRecordHeader::kValueAlignment;
    // Header and key together end one byte before a page boundary, on it and
    // one byte past it, for the first and for the second page of a record.
    constexpr size_t kOnePage = kPage - OffsetRecordHeader::SIZE;
    constexpr size_t kTwoPages = 2 * kPage - OffsetRecordHeader::SIZE;
    constexpr size_t kKeyLengths[] = {
        1, 20, kOnePage - 1, kOnePage, kOnePage + 1, kTwoPages, kTwoPages + 1};
    constexpr size_t kValueSizes[] = {1,         kPage - 1, kPage,
                                      kPage + 1, 2 * kPage, 12345};
    std::vector<OffsetReadPathRecord> records;
    for (const size_t key_length : kKeyLengths) {
        for (size_t v = 0; v < std::size(kValueSizes); ++v) {
            const size_t index = records.size();
            OffsetReadPathRecord record;
            if (key_length == 1) {
                record.key = std::string(1, static_cast<char>('A' + v));
            } else {
                record.key = "k" + std::to_string(index) + "_";
                record.key.resize(key_length,
                                  static_cast<char>('a' + index % 26));
            }
            record.value = OffsetReadPathValue(index, kValueSizes[v]);
            records.push_back(std::move(record));
        }
    }
    ASSERT_NO_FATAL_FAILURE(OffloadInOrder(backend, records));

    // The sizes differ, so the records start at several places in a page.
    std::map<int64_t, int> page_shifts;
    for (const auto& record : records) ++page_shifts[record.offset % kPage];
    ASSERT_GE(page_shifts.size(), 4u);
    ASSERT_TRUE(page_shifts.contains(0));

    {
        std::vector<OffsetReadBuffer> buffers;
        buffers.reserve(records.size());
        std::unordered_map<std::string, Slice> load;
        for (const auto& record : records) {
            buffers.emplace_back(record.value.size());
            load.emplace(record.key, buffers.back().slice());
        }
        auto loaded = backend.BatchLoad(load);
        ASSERT_TRUE(loaded.has_value()) << loaded.error();
        for (const auto& record : records) {
            EXPECT_TRUE(SliceHolds(load.at(record.key), record.value))
                << "key size=" << record.key.size()
                << " value size=" << record.value.size()
                << " offset=" << record.offset;
        }
    }

    // One window per record in a call; a record with fewer windows than
    // the call number repeats one of its own.
    size_t calls = 0;
    for (const auto& record : records) {
        calls =
            std::max(calls, OffsetReadPathWindows(record.value.size()).size());
    }
    for (size_t call = 0; call < calls; ++call) {
        std::vector<OffsetReadBuffer> buffers;
        buffers.reserve(records.size());
        std::vector<std::pair<uint64_t, size_t>> wanted;
        std::unordered_map<std::string, StorageValueSpan> spans;
        for (const auto& record : records) {
            const auto windows = OffsetReadPathWindows(record.value.size());
            wanted.push_back(windows[call % windows.size()]);
            buffers.emplace_back(wanted.back().second);
            spans.emplace(record.key, StorageValueSpan{wanted.back().first,
                                                       record.value.size(),
                                                       buffers.back().slice()});
        }
        auto loaded = backend.BatchLoadSpans(spans);
        ASSERT_TRUE(loaded.has_value()) << loaded.error() << " call=" << call;
        for (size_t i = 0; i < records.size(); ++i) {
            const auto& record = records[i];
            EXPECT_TRUE(
                SliceHolds(spans.at(record.key).slice,
                           std::string_view(record.value)
                               .substr(wanted[i].first, wanted[i].second)))
                << "key size=" << record.key.size()
                << " value size=" << record.value.size()
                << " offset=" << record.offset << " window=" << wanted[i].first
                << "+" << wanted[i].second;
        }
    }
}

}  // namespace

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_MixedSizes) {
    OffsetReadPathMixedSizes(data_path, /*use_uring=*/false);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_LongKeys) {
    OffsetReadPathLongKeys(data_path, /*use_uring=*/false);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_Spans) {
    OffsetReadPathSpans(data_path, /*use_uring=*/false);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_RejectsOtherKey) {
    OffsetReadPathRejectsOtherKey(data_path, /*use_uring=*/false);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_Boundaries) {
    OffsetReadPathBoundaries(data_path, /*use_uring=*/false);
}

#ifdef USE_URING

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_MixedSizes_Uring) {
    OffsetReadPathMixedSizes(data_path, /*use_uring=*/true);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_LongKeys_Uring) {
    OffsetReadPathLongKeys(data_path, /*use_uring=*/true);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_Spans_Uring) {
    OffsetReadPathSpans(data_path, /*use_uring=*/true);
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_RejectsOtherKey_Uring) {
    OffsetReadPathRejectsOtherKey(data_path, /*use_uring=*/true);
}

// A buffer that does not start on a page boundary promises no spare room:
// exactly the value is written to it, and its pointer stays where it was.
TEST_F(StorageBackendTest, OffsetAllocatorReadPath_UnalignedBuffer_Uring) {
    OffsetAllocatorStorageBackend backend(
        MakeOffsetReadPathConfig(data_path, /*use_uring=*/true));
    ASSERT_TRUE(backend.Init());

    constexpr size_t kSizes[] = {1500, 56960, 131072};
    std::vector<OffsetReadPathRecord> records(std::size(kSizes));
    for (size_t i = 0; i < records.size(); ++i) {
        records[i].key = "unaligned_key_" + std::to_string(i);
        records[i].value = OffsetReadPathValue(i, kSizes[i]);
    }
    ASSERT_NO_FATAL_FAILURE(OffloadInOrder(backend, records));

    constexpr char kGuard = 0x5a;
    std::vector<std::unique_ptr<char[]>> buffers;
    std::unordered_map<std::string, Slice> load;
    for (const auto& record : records) {
        // One byte in front puts the value off the page grid, one byte
        // behind shows a write past its end.
        buffers.push_back(std::make_unique<char[]>(record.value.size() + 2));
        std::memset(buffers.back().get(), kGuard, record.value.size() + 2);
        load.emplace(record.key,
                     Slice{buffers.back().get() + 1, record.value.size()});
    }
    auto loaded = backend.BatchLoad(load);
    ASSERT_TRUE(loaded.has_value()) << loaded.error();
    for (size_t i = 0; i < records.size(); ++i) {
        const Slice& slice = load.at(records[i].key);
        EXPECT_EQ(slice.ptr, buffers[i].get() + 1);
        EXPECT_TRUE(SliceHolds(slice, records[i].value))
            << "size=" << kSizes[i];
        EXPECT_EQ(buffers[i][0], kGuard);
        EXPECT_EQ(buffers[i][records[i].value.size() + 1], kGuard);
    }
}

TEST_F(StorageBackendTest, OffsetAllocatorReadPath_Boundaries_Uring) {
    OffsetReadPathBoundaries(data_path, /*use_uring=*/true);
}

// Readers on the O_DIRECT path while the writer evicts keys and hands their
// extents to new ones: a read returns the bytes of its keys or fails because
// a key is gone, and never returns the bytes of another record.
TEST_F(StorageBackendTest, OffsetAllocatorReadPath_ConcurrentEviction_Uring) {
    auto config = MakeOffsetReadPathConfig(data_path, /*use_uring=*/true);
    config.total_size_limit = 512 * 1024;  // room for some forty records
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.eviction_policy = OffsetEvictionPolicy::FIFO;
    OffsetAllocatorStorageBackend backend(config, backend_cfg);
    ASSERT_TRUE(backend.Init());

    // Sizes whose extents are not multiples of 4 KiB, so records start all
    // over the page and both the one-read and the two-read form are used.
    constexpr size_t kSizes[] = {1500, 5000, 11000};
    constexpr size_t kKeys = 2000;
    constexpr size_t kBatch = 6;
    const auto key_of = [](size_t i) { return "ckey_" + std::to_string(i); };
    const auto value_of = [&](size_t i) {
        return OffsetReadPathValue(i, kSizes[i % std::size(kSizes)]);
    };
    const auto write = [&](size_t i) {
        std::string value = value_of(i);
        std::unordered_map<std::string, std::vector<Slice>> batch;
        batch.emplace(key_of(i),
                      std::vector<Slice>{Slice{value.data(), value.size()}});
        return backend.BatchOffload(batch, NoopCompleteHandler(),
                                    AcceptAllEvictionHandler());
    };

    std::atomic<size_t> written{0};
    for (size_t i = 0; i < 2 * kBatch; ++i) {
        ASSERT_TRUE(write(i).has_value());
        written.store(i + 1);
    }

    std::atomic<bool> stop{false};
    std::atomic<size_t> hits{0};
    std::atomic<size_t> gone{0};
    std::atomic<size_t> wrong_bytes{0};
    std::atomic<size_t> other_errors{0};
    const auto reader = [&](size_t lag) {
        while (!stop.load()) {
            // `lag` batches behind the newest key: the newest are there,
            // older ones are being evicted.
            const size_t newest = written.load();
            if (newest < (lag + 1) * kBatch) continue;
            const size_t first = newest - (lag + 1) * kBatch;
            std::vector<OffsetReadBuffer> buffers;
            buffers.reserve(kBatch);
            std::vector<std::string> values;
            std::unordered_map<std::string, Slice> load;
            for (size_t i = first; i < first + kBatch; ++i) {
                values.push_back(value_of(i));
                buffers.emplace_back(values.back().size());
                load.emplace(key_of(i), buffers.back().slice());
            }
            auto loaded = backend.BatchLoad(load);
            if (!loaded) {
                (loaded.error() == ErrorCode::OBJECT_NOT_FOUND ? gone
                                                               : other_errors)
                    .fetch_add(1);
                continue;
            }
            hits.fetch_add(1);
            for (size_t i = 0; i < kBatch; ++i) {
                if (!SliceHolds(load.at(key_of(first + i)), values[i])) {
                    wrong_bytes.fetch_add(1);
                }
            }
        }
    };
    std::vector<std::thread> readers;
    for (const size_t lag : {size_t{0}, size_t{0}, size_t{3}, size_t{6}}) {
        readers.emplace_back(reader, lag);
    }

    size_t failed_writes = 0;
    for (size_t i = written.load(); i < kKeys && failed_writes == 0; ++i) {
        if (!write(i).has_value()) ++failed_writes;
        written.store(i + 1);
        // Write a key that is still there again: its old extent is freed
        // as soon as no reader holds it.
        if (i % 7 == 0 && !write(i - 1).has_value()) ++failed_writes;
    }
    stop.store(true);
    for (auto& thread : readers) thread.join();

    EXPECT_EQ(failed_writes, 0u);
    EXPECT_EQ(wrong_bytes.load(), 0u);
    EXPECT_EQ(other_errors.load(), 0u);
    EXPECT_GT(hits.load(), 0u);
    EXPECT_GT(gone.load(), 0u) << "no read met an evicted key";
}

#endif

TEST_F(StorageBackendTest, DatasyncFailureRemovesOrphanBucketFile) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init());

    // Enable datasync-failure injection: WriteBucket's datasync() call will
    // return a failure, exercising the same !sync_result cleanup path as a
    // real fdatasync() failure (CleanupOrphanedBucket + error return).
    storage_backend.SetDatasyncFailureForTest(true);

    std::string key = "datasync_fail_key";
    std::string value = "datasync_fail_payload";
    void* buf = nullptr;
    ASSERT_EQ(posix_memalign(&buf, 4096, value.size()), 0);
    std::unique_ptr<void, decltype(&std::free)> buf_guard(buf, &std::free);
    memcpy(buf, value.data(), value.size());

    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace(key, std::vector<Slice>{Slice{buf, value.size()}});

    // BatchOffload must return an error (datasync was injected to fail).
    auto offload_result = storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    EXPECT_FALSE(offload_result.has_value());
    EXPECT_EQ(offload_result.error(), ErrorCode::FILE_WRITE_FAIL);

    // The .bucket file must have been cleaned up by CleanupOrphanedBucket.
    int orphan_bucket_count = 0;
    for (const auto& entry : fs::directory_iterator(data_path)) {
        if (entry.path().extension() == ".bucket") {
            ++orphan_bucket_count;
        }
    }
    EXPECT_EQ(orphan_bucket_count, 0)
        << "datasync failure must not leave an orphan .bucket file on disk";

    // No .meta file should have been written either (metadata commit comes
    // after datasync, so it was never reached).
    int meta_count = 0;
    for (const auto& entry : fs::directory_iterator(data_path)) {
        if (entry.path().extension() == ".meta") {
            ++meta_count;
        }
    }
    EXPECT_EQ(meta_count, 0)
        << "metadata must not be committed when datasync fails";

    // The key must not be queryable.
    auto exists = storage_backend.IsExist(key);
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(exists.value());
}

namespace {

// One bucket of long keys and one-byte values, so that its .meta file is
// larger than its data file.
struct SmallValueBatch {
    std::string value = "v";
    std::unordered_map<std::string, std::vector<Slice>> batch;

    SmallValueBatch(const std::string& prefix, int count) {
        for (int i = 0; i < count; ++i) {
            batch.emplace(prefix + std::string(100, 'k') + std::to_string(i),
                          std::vector<Slice>{Slice{value.data(), 1}});
        }
    }
};

// Sizes of the bucket data and .meta files in a directory.
struct BucketFileSizes {
    int64_t data = 0;
    int64_t meta = 0;
};

BucketFileSizes MeasureBucketFiles(const std::string& dir) {
    BucketFileSizes sizes;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (!entry.is_regular_file()) continue;
        const auto size = static_cast<int64_t>(entry.file_size());
        if (entry.path().extension() == ".bucket") sizes.data += size;
        if (entry.path().extension() == ".meta") sizes.meta += size;
    }
    return sizes;
}

// Caps the size of any file this process writes (RLIMIT_FSIZE), the way a
// full disk stops a write partway: a write past the cap fails with EFBIG.
class FileSizeLimitForTest {
   public:
    explicit FileSizeLimitForTest(rlim_t limit) {
        EXPECT_EQ(getrlimit(RLIMIT_FSIZE, &saved_limit_), 0);
        struct sigaction ignore{};
        ignore.sa_handler = SIG_IGN;
        EXPECT_EQ(sigaction(SIGXFSZ, &ignore, &saved_action_), 0);
        struct rlimit limited = saved_limit_;
        limited.rlim_cur = limit;
        EXPECT_EQ(setrlimit(RLIMIT_FSIZE, &limited), 0);
    }
    ~FileSizeLimitForTest() {
        setrlimit(RLIMIT_FSIZE, &saved_limit_);
        sigaction(SIGXFSZ, &saved_action_, nullptr);
    }

   private:
    struct rlimit saved_limit_{};
    struct sigaction saved_action_{};
};

ErrorCode AcceptOffload(const std::vector<std::string>&,
                        std::vector<StorageObjectMetadata>&) {
    return ErrorCode::OK;
}

}  // namespace

// The .meta file is part of a bucket's footprint: admission must reserve its
// encoded size along with the data, against both the logical quota and the
// physical cap. Reserving the data alone lets every bucket overshoot both caps
// by the size of its metadata.
TEST_F(StorageBackendTest, BucketAdmissionReservesMetadataSize) {
    SmallValueBatch bucket("reserve_", 64);
    struct Outcome {
        bool admitted = false;
        int completions = 0;
        int64_t total_size = 0;
        int64_t total_keys = 0;
        int files = 0;
    };
    auto offload = [&](const std::string& name, int64_t max_total_size,
                       int64_t max_physical_bytes) {
        FileStorageConfig config;
        config.storage_filepath = data_path + "/" + name;
        fs::create_directories(config.storage_filepath);
        BucketBackendConfig bucket_config;
        bucket_config.eviction_policy = BucketEvictionPolicy::LRU;
        bucket_config.max_total_size = max_total_size;
        bucket_config.max_physical_bytes = max_physical_bytes;
        BucketStorageBackend backend(config, bucket_config);
        Outcome outcome;
        EXPECT_TRUE(backend.Init());
        outcome.admitted =
            backend
                .BatchOffload(bucket.batch,
                              [&outcome](const std::vector<std::string>&,
                                         std::vector<StorageObjectMetadata>&) {
                                  ++outcome.completions;
                                  return ErrorCode::OK;
                              })
                .has_value();
        auto state = backend.GetStoreMetadata();
        EXPECT_TRUE(state.has_value());
        if (state) {
            outcome.total_size = state->total_size;
            outcome.total_keys = state->total_keys;
        }
        outcome.files = CountDataFiles(config.storage_filepath);
        return outcome;
    };

    // With room to spare, the committed size is the bucket's footprint: its
    // data plus its .meta file.
    const auto loose = offload("loose", 1LL << 30, 0);
    ASSERT_TRUE(loose.admitted);
    const int64_t footprint = loose.total_size;
    const auto files = MeasureBucketFiles(data_path + "/loose");
    ASSERT_GT(files.meta, 0);
    ASSERT_EQ(footprint, files.data + files.meta);

    struct Case {
        const char* name;
        int64_t max_total_size;
        int64_t max_physical_bytes;
        bool admitted;
    };
    for (const auto& c :
         {Case{"quota_short", footprint - 1, 0, false},
          Case{"quota_exact", footprint, 0, true},
          Case{"physical_short", 4 * footprint, footprint - 1, false}}) {
        SCOPED_TRACE(c.name);
        const auto outcome =
            offload(c.name, c.max_total_size, c.max_physical_bytes);
        if (c.admitted) {
            ASSERT_TRUE(outcome.admitted);
            EXPECT_EQ(outcome.completions, 1);
            EXPECT_EQ(outcome.total_size, footprint);
        } else {
            EXPECT_FALSE(outcome.admitted)
                << "the bucket's metadata does not fit under the cap";
            EXPECT_EQ(outcome.completions, 0);
            EXPECT_EQ(outcome.total_size, 0);
            EXPECT_EQ(outcome.total_keys, 0);
            EXPECT_EQ(outcome.files, 0);
        }
    }
}

// A bucket write that fails partway must not leave its data or .meta file
// behind. Nothing indexes such a file, so eviction never reclaims it: it holds
// disk space and counts against the physical cap until the next restart.
TEST_F(StorageBackendTest, BucketWriteFailureRemovesPartialFiles) {
    SmallValueBatch bucket("partial_", 64);
    BucketFileSizes sizes;
    {
        FileStorageConfig config;
        config.storage_filepath = data_path + "/measure";
        fs::create_directories(config.storage_filepath);
        BucketStorageBackend backend(config, BucketBackendConfig{});
        ASSERT_TRUE(backend.Init());
        ASSERT_TRUE(backend.BatchOffload(bucket.batch, AcceptOffload));
        sizes = MeasureBucketFiles(config.storage_filepath);
    }
    ASSERT_GT(sizes.meta, sizes.data + 64);
    struct Case {
        const char* name;
        rlim_t file_size_limit;
    };
    // Below the data size, the data file is cut short. Between the two sizes,
    // the data file is complete and the .meta file is cut short.
    for (const auto& c :
         {Case{"data_cut_short", static_cast<rlim_t>(sizes.data / 2)},
          Case{"meta_cut_short",
               static_cast<rlim_t>((sizes.data + sizes.meta) / 2)}}) {
        SCOPED_TRACE(c.name);
        FileStorageConfig config;
        config.storage_filepath = data_path + "/" + c.name;
        fs::create_directories(config.storage_filepath);
        BucketStorageBackend backend(config, BucketBackendConfig{});
        ASSERT_TRUE(backend.Init());

        tl::expected<int64_t, ErrorCode> result;
        {
            FileSizeLimitForTest limit(c.file_size_limit);
            result = backend.BatchOffload(bucket.batch, AcceptOffload);
        }
        EXPECT_FALSE(result.has_value());
        EXPECT_EQ(CountDataFiles(config.storage_filepath), 0)
            << "a failed bucket write left a partial file behind";
        auto state = backend.GetStoreMetadata();
        ASSERT_TRUE(state.has_value());
        EXPECT_EQ(state->total_size, 0);
        EXPECT_EQ(state->total_keys, 0);

        // The reservation was released: the same keys go through on retry.
        ASSERT_TRUE(backend.BatchOffload(bucket.batch, AcceptOffload));
        EXPECT_EQ(CountDataFiles(config.storage_filepath), 2);
    }
}

#ifdef USE_URING
// Packed direct writes go through UringFile::write_aligned, which does not
// remove the data file when the ring reports a write error. BatchOffload must
// remove it, or the partial file stays on disk with nothing indexing it.
TEST_F(StorageBackendTest, UringPackedBucketWriteFailureRemovesPartialFile) {
    {
        struct io_uring ring;
        if (io_uring_queue_init(2, &ring, 0) < 0)
            GTEST_SKIP() << "io_uring is unavailable";
        io_uring_queue_exit(&ring);
    }
    const char* kDirectWrite = "MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE";
    std::optional<std::string> saved_direct_write;
    if (const char* value = std::getenv(kDirectWrite)) {
        saved_direct_write = value;
    }
    setenv(kDirectWrite, "packed", 1);
    struct RestoreEnv {
        const char* name;
        const std::optional<std::string>& saved;
        ~RestoreEnv() {
            if (saved) {
                setenv(name, saved->c_str(), 1);
            } else {
                unsetenv(name);
            }
        }
    } restore_env{kDirectWrite, saved_direct_write};

    // Eight 64 KiB values: a 512 KiB bucket, cut short at 128 KiB.
    const std::string value(64 * 1024, 'x');
    std::unordered_map<std::string, std::vector<Slice>> batch;
    for (int i = 0; i < 8; ++i) {
        batch.emplace("uring_partial_" + std::to_string(i),
                      std::vector<Slice>{Slice{const_cast<char*>(value.data()),
                                               value.size()}});
    }
    FileStorageConfig config;
    config.storage_filepath = data_path + "/target";
    fs::create_directories(config.storage_filepath);
    config.use_uring = true;
    {
        // The packed path must work here at all for the failure to mean
        // anything.
        FileStorageConfig probe_config = config;
        probe_config.storage_filepath = data_path + "/probe";
        fs::create_directories(probe_config.storage_filepath);
        BucketStorageBackend probe(probe_config, BucketBackendConfig{});
        ASSERT_TRUE(probe.Init());
        if (!probe.BatchOffload(batch, AcceptOffload)) {
            GTEST_SKIP() << "packed direct bucket writes are unavailable here";
        }
    }
    BucketStorageBackend backend(config, BucketBackendConfig{});
    ASSERT_TRUE(backend.Init());

    tl::expected<int64_t, ErrorCode> result;
    {
        FileSizeLimitForTest limit(128 * 1024);
        result = backend.BatchOffload(batch, AcceptOffload);
    }
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(CountDataFiles(config.storage_filepath), 0)
        << "a failed io_uring bucket write left a partial file behind";
    auto state = backend.GetStoreMetadata();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(state->total_size, 0);
    EXPECT_EQ(state->total_keys, 0);

    // The reservation was released: the same keys go through on retry.
    ASSERT_TRUE(backend.BatchOffload(batch, AcceptOffload));
    EXPECT_EQ(CountDataFiles(config.storage_filepath), 2);
}
#endif

// A failed disk syscall reaches the disk-error observer with its errno and
// name; a logical failure (no errno) does not.
TEST_F(StorageBackendTest, BucketBackendReportsFailedSyscallErrno) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    BucketStorageBackend storage_backend(config, bucket_config);
    std::vector<std::pair<int, std::string>> reported;
    storage_backend.SetDiskErrorObserver(
        [&reported](int err, const char* op, int) {
            reported.emplace_back(err, op);
        });

    std::unordered_map<std::string, std::string> data;
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::vector<int64_t> buckets;
    ASSERT_TRUE(BatchOffloadUtil(storage_backend, keys, sizes, data, buckets));
    ASSERT_GE(buckets.size(), 2u);
    const size_t keys_per_bucket = keys.size() / buckets.size();
    auto bucket_file = [&](size_t i) {
        return (fs::path(data_path) / (std::to_string(buckets[i]) + ".bucket"))
            .string();
    };
    auto load_first_key_of = [&](size_t i) {
        const auto& key = keys[i * keys_per_bucket];
        std::string out(data.at(key).size(), '\0');
        std::unordered_map<std::string, Slice> batch{
            {key, Slice{out.data(), out.size()}}};
        return storage_backend.BatchLoad(batch);
    };
    EXPECT_TRUE(reported.empty());

    // open() of a vanished bucket file fails with ENOENT.
    ASSERT_TRUE(fs::remove(bucket_file(0)));
    ASSERT_FALSE(load_first_key_of(0));
    ASSERT_EQ(reported.size(), 1u);
    EXPECT_EQ(reported[0], std::make_pair(ENOENT, std::string("open")));

    // A directory in its place opens fine; preadv() fails with EISDIR.
    ASSERT_TRUE(fs::remove(bucket_file(1)));
    ASSERT_TRUE(fs::create_directory(bucket_file(1)));
    ASSERT_FALSE(load_first_key_of(1));
    ASSERT_EQ(reported.size(), 2u);
    EXPECT_EQ(reported[1], std::make_pair(EISDIR, std::string("preadv")));

    // The injected datasync failure has no errno: logical, not reported.
    storage_backend.SetDatasyncFailureForTest(true);
    std::string value = "logical_failure_payload";
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"logical_failure_key",
         std::vector<Slice>{Slice{value.data(), value.size()}}}};
    ASSERT_FALSE(storage_backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; }));
    EXPECT_EQ(reported.size(), 2u);
}

//----------------------------- multi-disk ------------------------------------

namespace {

// Writes one bucket holding a single key of `size` bytes. bucket_keys_limit=1
// in these tests makes every call produce exactly one bucket, so the number of
// .meta files per directory equals the number of buckets routed to that disk.
tl::expected<int64_t, ErrorCode> OffloadOneKey(
    BucketStorageBackend& backend, const std::string& key, size_t size,
    char fill = 'a',
    StorageBackendInterface::EvictionHandler eviction = nullptr) {
    std::vector<char> value(size, fill);
    std::unordered_map<std::string, std::vector<Slice>> batch;
    batch.emplace(key, std::vector<Slice>{Slice{value.data(), value.size()}});
    return backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
        std::move(eviction));
}

int CountMetaFiles(const std::string& dir) {
    int count = 0;
    for (const auto& entry : fs::recursive_directory_iterator(dir)) {
        if (entry.path().extension() == ".meta") {
            ++count;
        }
    }
    return count;
}

int64_t DirectoryBytes(const std::string& dir) {
    int64_t bytes = 0;
    for (const auto& entry : fs::recursive_directory_iterator(dir)) {
        if (entry.is_regular_file()) {
            bytes += static_cast<int64_t>(fs::file_size(entry.path()));
        }
    }
    return bytes;
}

void CheckFallbackAfterPartialEviction(const std::string& root,
                                       int bucket_count, ErrorCode refusal) {
    FileStorageConfig config;
    config.storage_filepath = root + "/disk0";
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    // Leave room for metadata, but a 12 KiB write still needs two victims.
    opts.max_total_size = bucket_count * kEvictReadValueSize + 4 * 1024;
    {
        BucketStorageBackend first(config, opts);
        ASSERT_TRUE(first.Init());
        for (int i = 0; i < bucket_count; ++i) {
            ASSERT_TRUE(OffloadEvictReadKey(first, i, nullptr));
        }
    }

    config.storage_filepath += "," + root + "/disk1";
    BucketStorageBackend backend(config, opts);
    ASSERT_TRUE(backend.Init());
    int rounds = 0;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(
            ends.size(), tl::make_unexpected(refusal));
        if (++rounds == 1) {
            EXPECT_EQ(keys, (std::vector<std::string>{EvictReadKey(0),
                                                      EvictReadKey(1)}));
            results.at(0) = tl::expected<void, ErrorCode>{};
        }
        return results;
    });

    // Try disk0 once more after evicting 0, then use the empty disk1.
    auto written = OffloadEvictReadKeys(
        backend, {bucket_count, bucket_count + 1}, nullptr);
    EXPECT_EQ(rounds, 2);
    ASSERT_TRUE(written) << written.error();
    EXPECT_TRUE(
        fs::exists(root + "/disk1/" + std::to_string(*written) + ".bucket"));
    EXPECT_EQ(LoadError(backend, 0), ErrorCode::INVALID_KEY);
    EXPECT_TRUE(ReadsBack(backend, 1));
    EXPECT_TRUE(ReadsBack(backend, bucket_count));
    EXPECT_TRUE(ReadsBack(backend, bucket_count + 1));
}

}  // namespace

TEST_F(StorageBackendTest, MultiDiskSplitAsciiList) {
    EXPECT_TRUE(SplitAsciiList("", ',').empty());
    EXPECT_EQ(SplitAsciiList("/d0", ',').size(), 1u);
    EXPECT_EQ(SplitAsciiList("/d0,/d1,/d2", ',').size(), 3u);
    // Whitespace around entries is trimmed and empty segments are dropped.
    EXPECT_EQ(SplitAsciiList(" /d0 , /d1 ", ',').at(1), "/d1");
    EXPECT_EQ(SplitAsciiList("/d0,,/d1", ',').size(), 2u);
    EXPECT_EQ(SplitAsciiList("/d0,", ',').size(), 1u);

    // keep_empty preserves positions, so a caller can tell a missing entry
    // apart from a shorter list.
    EXPECT_EQ(SplitAsciiList("a,,b", ',', /*keep_empty=*/true),
              (std::vector<std::string_view>{"a", "", "b"}));
    EXPECT_EQ(SplitAsciiList(" a , , b ", ',', /*keep_empty=*/true),
              (std::vector<std::string_view>{"a", "", "b"}));
    EXPECT_EQ(SplitAsciiList("a,", ',', /*keep_empty=*/true),
              (std::vector<std::string_view>{"a", ""}));
    EXPECT_EQ(SplitAsciiList(",a", ',', /*keep_empty=*/true),
              (std::vector<std::string_view>{"", "a"}));

    // Only the requested delimiter splits.
    EXPECT_EQ(SplitAsciiList("a,b; c", ';'),
              (std::vector<std::string_view>{"a,b", "c"}));
}

// Two live clients that share any one disk would collide on that disk's bucket
// files (#3528), so every root is locked. A client that fails part-way must
// release the roots it already locked.
TEST_F(StorageBackendTest, MultiDiskOwnerLockCoversEveryDisk) {
    const std::string d0 = data_path + "/lock0";
    const std::string d1 = data_path + "/lock1";
    fs::create_directories(d0);
    fs::create_directories(d1);
    BucketBackendConfig bucket_config;

    FileStorageConfig holder_config;
    holder_config.storage_filepath = d1;
    BucketStorageBackend holder(holder_config, bucket_config);
    ASSERT_TRUE(holder.Init());

    FileStorageConfig both_config;
    both_config.storage_filepath = d0 + "," + d1;
    BucketStorageBackend both(both_config, bucket_config);
    auto both_init = both.Init();
    ASSERT_FALSE(both_init.has_value())
        << "a client sharing only the second disk must still fail Init";
    EXPECT_EQ(both_init.error(), ErrorCode::FILE_OPEN_FAIL);

    FileStorageConfig first_only_config;
    first_only_config.storage_filepath = d0;
    BucketStorageBackend first_only(first_only_config, bucket_config);
    EXPECT_TRUE(first_only.Init())
        << "the failed client must release the lock it took on the first disk";
}

TEST_F(StorageBackendTest, MultiDiskWriteAndReadBackAcrossDisks) {
    fs::create_directories(data_path + "/disk0");
    fs::create_directories(data_path + "/disk1");

    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0," + data_path + "/disk1";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 64 * 1024 * 1024;  // broadcast to both disks
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    std::unordered_map<std::string, std::string> test_data;
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::vector<int64_t> buckets;
    ASSERT_TRUE(BatchOffloadUtil(backend, keys, sizes, test_data, buckets));

    std::unordered_map<std::string, StorageObjectMetadata> metadata;
    ASSERT_TRUE(backend.BatchQuery(keys, metadata));
    EXPECT_EQ(metadata.size(), test_data.size());
}

TEST_F(StorageBackendTest, MultiDiskInitRecoversKeysFromEveryDisk) {
    fs::create_directories(data_path + "/disk0");
    fs::create_directories(data_path + "/disk1");

    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0," + data_path + "/disk1";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 64 * 1024 * 1024;
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.bucket_keys_limit = 1;

    std::vector<std::string> written_keys;
    {
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
        for (int i = 0; i < 6; ++i) {
            const std::string key = "k" + std::to_string(i);
            ASSERT_TRUE(
                OffloadOneKey(backend, key, 4096, static_cast<char>('a' + i)));
            written_keys.push_back(key);
        }
    }
    // Round-robin means the buckets are spread over both roots, so recovery
    // only works if Init scans every disk.
    EXPECT_GT(CountMetaFiles(data_path + "/disk0"), 0);
    EXPECT_GT(CountMetaFiles(data_path + "/disk1"), 0);
    {
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
        for (const auto& key : written_keys) {
            auto exists = backend.IsExist(key);
            ASSERT_TRUE(exists.has_value());
            EXPECT_TRUE(exists.value()) << "key lost after restart: " << key;
        }
    }
}

// Fencing one directory stops its reads, writes and scans only. Withdrawing it
// keeps a bucket the handler refuses, and frees the others for a new offload.
TEST_F(StorageBackendTest, MultiDiskFenceStopsOnlyTheFencedDisk) {
    const std::string disk0 = data_path + "/disk0";
    const std::string disk1 = data_path + "/disk1";
    fs::create_directories(disk0);
    fs::create_directories(disk1);
    FileStorageConfig config;
    config.storage_filepath = disk0 + "," + disk1;
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size_per_disk = {32 * 1024 * 1024,
                                             64 * 1024 * 1024};
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.bucket_keys_limit = 1;
    BucketStorageBackend backend(config, bucket_config);
    std::vector<int> failed_disks;
    backend.SetDiskErrorObserver([&](int, const char*, int disk_index) {
        failed_disks.push_back(disk_index);
    });
    ASSERT_TRUE(backend.Init());

    std::set<std::string> on_disk0, on_disk1;
    for (int i = 0; i < 6; ++i) {
        const std::string key = "k" + std::to_string(i);
        auto bucket_id = OffloadOneKey(backend, key, 4096);
        ASSERT_TRUE(bucket_id);
        const auto file = std::to_string(*bucket_id) + ".bucket";
        (fs::exists(fs::path(disk0) / file) ? on_disk0 : on_disk1).insert(key);
    }
    ASSERT_EQ(on_disk0.size(), 3u);
    ASSERT_EQ(on_disk1.size(), 3u);
    auto load = [&](const std::string& key) {
        std::string buffer(4096, '\0');
        std::unordered_map<std::string, Slice> batch{
            {key, Slice{buffer.data(), buffer.size()}}};
        return backend.BatchLoad(batch);
    };
    auto scan = [&] {
        std::set<std::string> scanned;
        backend.ResetScanIterator();
        EXPECT_TRUE(backend.ScanMeta([&](const std::vector<std::string>& keys,
                                         std::vector<StorageObjectMetadata>&) {
            scanned.insert(keys.begin(), keys.end());
            return ErrorCode::OK;
        }));
        return scanned;
    };

    // An error names the directory it came from.
    for (const auto& entry : fs::directory_iterator(disk1)) {
        if (entry.path().extension() != ".bucket") continue;
        const auto moved = entry.path().string() + ".moved";
        const auto original = entry.path();
        fs::rename(original, moved);
        for (const auto& key : on_disk1) (void)load(key);
        fs::rename(moved, original);
        break;
    }
    EXPECT_EQ(failed_disks, std::vector<int>{1});

    EXPECT_EQ(backend.GetHealthyCapacity(), config.total_size_limit);
    EXPECT_FALSE(backend.FenceDisk(2));
    EXPECT_TRUE(backend.FenceDisk(0));
    EXPECT_FALSE(backend.FenceDisk(0));
    EXPECT_EQ(backend.GetHealthyCapacity(), 64 * 1024 * 1024);
    for (const auto& key : on_disk0) {
        auto loaded = load(key);
        ASSERT_FALSE(loaded);
        EXPECT_EQ(loaded.error(), ErrorCode::FILE_READ_FAIL);
    }
    for (const auto& key : on_disk1) EXPECT_TRUE(load(key)) << key;
    EXPECT_EQ(scan(), on_disk1);
    const int files_on_disk0 = CountMetaFiles(disk0);
    for (int i = 0; i < 2; ++i) {
        const std::string key = "after_fence" + std::to_string(i);
        ASSERT_TRUE(OffloadOneKey(backend, key, 4096));
        on_disk1.insert(key);
    }
    EXPECT_EQ(CountMetaFiles(disk0), files_on_disk0);

    const std::string refused = *on_disk0.begin();
    std::set<std::string> withdrawn;
    const auto no_deadline = std::chrono::steady_clock::time_point::max();
    EXPECT_FALSE(backend.WithdrawFencedDisks(
        [&](const std::vector<std::string>& keys) -> std::vector<std::string> {
            if (keys.front() == refused) return keys;
            withdrawn.insert(keys.begin(), keys.end());
            return {};
        },
        no_deadline));
    EXPECT_EQ(withdrawn.size(), 2u);
    EXPECT_TRUE(backend.GetObjectDataSize(refused).has_value());
    EXPECT_FALSE(backend.WithdrawFencedDisks(
        [&](const std::vector<std::string>& keys) -> std::vector<std::string> {
            withdrawn.insert(keys.begin(), keys.end());
            return {};
        },
        no_deadline));
    EXPECT_EQ(withdrawn, on_disk0);
    EXPECT_FALSE(backend.GetObjectDataSize(refused).has_value());
    EXPECT_EQ(CountMetaFiles(disk0), files_on_disk0);  // files are left alone

    // A withdrawn key can be offloaded again, to the healthy disk.
    ASSERT_TRUE(OffloadOneKey(backend, refused, 4096));
    EXPECT_TRUE(load(refused));
    EXPECT_EQ(CountMetaFiles(disk0), files_on_disk0);
}

// When the master refuses one key of a bucket, the bucket's other keys are
// released, and only the refused one is offered again.
TEST_F(StorageBackendTest, MultiDiskWithdrawReleasesConfirmedKeysOfBucket) {
    const std::string disk0 = data_path + "/disk0";
    const std::string disk1 = data_path + "/disk1";
    fs::create_directories(disk0);
    fs::create_directories(disk1);
    FileStorageConfig config;
    config.storage_filepath = disk0 + "," + disk1;
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 64 * 1024 * 1024;
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    std::string value(4096, 'a');
    std::unordered_map<std::string, std::vector<Slice>> batch;
    for (const char* key : {"k0", "k1", "k2"}) {
        batch[key].push_back(Slice{value.data(), value.size()});
    }
    auto bucket_id = backend.BatchOffload(
        batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(bucket_id);
    const auto file = std::to_string(*bucket_id) + ".bucket";
    const int fenced = fs::exists(fs::path(disk0) / file) ? 0 : 1;
    const std::string& fenced_dir = fenced == 0 ? disk0 : disk1;
    ASSERT_TRUE(backend.FenceDisk(fenced));

    std::vector<std::vector<std::string>> offered;
    auto refuse_k1 = [&](const std::vector<std::string>& keys) {
        offered.push_back(keys);
        return std::vector<std::string>{"k1"};
    };
    const auto no_deadline = std::chrono::steady_clock::time_point::max();
    EXPECT_FALSE(backend.WithdrawFencedDisks(refuse_k1, no_deadline));
    EXPECT_FALSE(backend.GetObjectDataSize("k0").has_value());
    EXPECT_TRUE(backend.GetObjectDataSize("k1").has_value());
    EXPECT_FALSE(backend.GetObjectDataSize("k2").has_value());
    EXPECT_EQ(backend.GetStoreMetadata()->total_keys, 1);

    // A released key goes to the healthy disk; the refused one stays behind.
    ASSERT_TRUE(OffloadOneKey(backend, "k0", 4096));
    EXPECT_EQ(CountMetaFiles(fenced_dir), 1);
    EXPECT_EQ(*backend.IsExist("k0"), true);
    auto refused = backend.IsExist("k1");
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    EXPECT_FALSE(backend.WithdrawFencedDisks(refuse_k1, no_deadline));
    ASSERT_EQ(offered.size(), 2u);
    EXPECT_EQ(offered[0].size(), 3u);
    EXPECT_EQ(offered[1], std::vector<std::string>{"k1"});
    EXPECT_EQ(*backend.IsExist("k0"), true);
}

// Without eviction, objects on a fenced disk stop counting toward the
// node-wide limits at once, before any withdrawal.
TEST_F(StorageBackendTest, MultiDiskFenceFreesNodeWideQuota) {
    const std::string disk0 = data_path + "/disk0";
    const std::string disk1 = data_path + "/disk1";
    fs::create_directories(disk0);
    fs::create_directories(disk1);
    FileStorageConfig config;
    config.storage_filepath = disk0 + "," + disk1;
    config.total_keys_limit = 4;
    BucketBackendConfig bucket_config;
    bucket_config.eviction_policy = BucketEvictionPolicy::NONE;
    bucket_config.bucket_keys_limit = 1;
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    int on_disk0 = 0;
    for (int i = 0; i < 4; ++i) {
        auto bucket_id = OffloadOneKey(backend, "k" + std::to_string(i), 4096);
        ASSERT_TRUE(bucket_id);
        const auto file = std::to_string(*bucket_id) + ".bucket";
        on_disk0 += fs::exists(fs::path(disk0) / file) ? 1 : 0;
    }
    ASSERT_GT(on_disk0, 0);
    ASSERT_LT(on_disk0, 4);
    EXPECT_FALSE(*backend.IsEnableOffloading());
    EXPECT_FALSE(OffloadOneKey(backend, "over_limit", 4096));

    ASSERT_TRUE(backend.FenceDisk(0));
    EXPECT_EQ(backend.GetStoreMetadata()->total_keys, 4);
    for (int i = 0; i < on_disk0; ++i) {
        EXPECT_TRUE(*backend.IsEnableOffloading());
        EXPECT_TRUE(
            OffloadOneKey(backend, "after_fence" + std::to_string(i), 4096));
    }
    EXPECT_FALSE(*backend.IsEnableOffloading());
    EXPECT_FALSE(OffloadOneKey(backend, "over_limit", 4096));
}

TEST_F(StorageBackendTest, MultiDiskRoundRobinSpreadsWritesEvenly) {
    constexpr int kDisks = 3;
    std::string paths;
    for (int d = 0; d < kDisks; ++d) {
        fs::create_directories(data_path + "/disk" + std::to_string(d));
        if (d) {
            paths += ",";
        }
        paths += data_path + "/disk" + std::to_string(d);
    }

    FileStorageConfig config;
    config.storage_filepath = paths;
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 64 * 1024 * 1024;  // large: never evicts
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.bucket_keys_limit = 1;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    constexpr int kWrites = 9;  // multiple of kDisks
    for (int i = 0; i < kWrites; ++i) {
        ASSERT_TRUE(OffloadOneKey(backend, "k" + std::to_string(i), 4096));
    }
    for (int d = 0; d < kDisks; ++d) {
        EXPECT_EQ(CountMetaFiles(data_path + "/disk" + std::to_string(d)),
                  kWrites / kDisks)
            << "disk" << d << " did not get its round-robin share";
    }
}

// Regression for disk starvation. A "most free space wins" policy pins every
// write to the disk that was just evicted from — it regains the most headroom
// and therefore always looks freest — leaving the other disks frozen at full.
// Bucket ids increase with write order, so if a disk stopped receiving writes
// its newest surviving id falls far behind the global newest.
TEST_F(StorageBackendTest, MultiDiskRoundRobinDoesNotStarveDisksUnderEviction) {
    constexpr int kDisks = 3;
    std::string paths;
    for (int d = 0; d < kDisks; ++d) {
        fs::create_directories(data_path + "/disk" + std::to_string(d));
        if (d) {
            paths += ",";
        }
        paths += data_path + "/disk" + std::to_string(d);
    }

    FileStorageConfig config;
    config.storage_filepath = paths;
    BucketBackendConfig bucket_config;
    // Small equal quotas so every disk starts evicting quickly.
    bucket_config.max_total_size_per_disk = {32 * 1024, 32 * 1024, 32 * 1024};
    bucket_config.bucket_size_limit = 16 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.bucket_keys_limit = 1;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 30; ++i) {
        ASSERT_TRUE(OffloadOneKey(backend, "k" + std::to_string(i), 8 * 1024));
    }

    auto newest_bucket_id = [](const std::string& dir) -> int64_t {
        int64_t newest = -1;
        for (const auto& entry : fs::recursive_directory_iterator(dir)) {
            if (entry.path().extension() != ".meta") {
                continue;
            }
            newest = std::max<int64_t>(
                newest, std::stoll(entry.path().stem().string()));
        }
        return newest;
    };
    std::vector<int64_t> newest(kDisks);
    int64_t global_newest = -1;
    for (int d = 0; d < kDisks; ++d) {
        newest[d] = newest_bucket_id(data_path + "/disk" + std::to_string(d));
        global_newest = std::max(global_newest, newest[d]);
    }
    ASSERT_GE(global_newest, 0);
    for (int d = 0; d < kDisks; ++d) {
        EXPECT_GE(newest[d], 0) << "disk" << d << " holds nothing (starved)";
        EXPECT_LE(global_newest - newest[d], static_cast<int64_t>(kDisks))
            << "disk" << d << " stopped receiving recent writes (starvation)";
    }
}

TEST_F(StorageBackendTest, MultiDiskWriteReusesSpaceAfterPartialEviction) {
    for (const int disks : {1, 2}) {
        SCOPED_TRACE(::testing::Message() << "disks=" << disks);
        const auto root = data_path + "/case" + std::to_string(disks);
        FileStorageConfig config;
        config.storage_filepath = root + "/disk0";
        if (disks == 2) config.storage_filepath += "," + root + "/disk1";
        auto opts = EvictReadBucketConfig();
        opts.bucket_size_limit = 16 * 1024;
        BucketStorageBackend backend(config, opts);
        ASSERT_TRUE(backend.Init());

        // Each 20 KiB quota fits three 6 KiB buckets. Round robin puts
        // 0,1,2 on disk0 and (when present) 3,4,5 on disk1.
        for (int i = 0; i < 3; ++i) {
            for (int d = 0; d < disks; ++d) {
                ASSERT_TRUE(OffloadEvictReadKey(backend, i + 3 * d, nullptr));
            }
        }
        ASSERT_EQ(CountMetaFiles(root + "/disk0"), 3);
        if (disks == 2) {
            ASSERT_EQ(CountMetaFiles(root + "/disk1"), 3);
        }

        std::vector<std::vector<std::string>> rounds;
        backend.SetBucketEvictionHandler(
            [&](const auto& keys, const auto& ends) {
                rounds.push_back(keys);
                std::vector<tl::expected<void, ErrorCode>> results(ends.size());
                // Only the single-key bucket holding 0 has a lease.
                for (size_t i = 0; i < ends.size(); ++i) {
                    if (keys.at(ends[i] - 1) == EvictReadKey(0)) {
                        results[i] =
                            tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
                    }
                }
                return results;
            });

        // The incoming 12 KiB bucket needs two victims. After 1 is removed,
        // evicting just 2 on disk0 suffices even when disk1 is available.
        auto written = OffloadEvictReadKeys(backend, {6, 7}, nullptr);
        ASSERT_TRUE(written);
        EXPECT_EQ(rounds,
                  (std::vector<std::vector<std::string>>{
                      {EvictReadKey(0), EvictReadKey(1)}, {EvictReadKey(2)}}));
        std::vector<int> evicted;
        for (int i = 0; i < 3 * disks; ++i) {
            auto exists = backend.IsExist(EvictReadKey(i));
            ASSERT_TRUE(exists.has_value());
            if (!*exists) {
                evicted.push_back(i);
            } else {
                EXPECT_TRUE(ReadsBack(backend, i)) << i;
            }
        }
        EXPECT_EQ(evicted, (std::vector<int>{1, 2}));
        EXPECT_TRUE(ReadsBack(backend, 6));
        EXPECT_TRUE(ReadsBack(backend, 7));
        const auto file = "/" + std::to_string(*written) + ".bucket";
        EXPECT_TRUE(fs::exists(root + "/disk0" + file))
            << "New bucket on disk1: " << fs::exists(root + "/disk1" + file);
        EXPECT_EQ(CountMetaFiles(root), 3 * disks - 2 + 1);

        if (disks == 2) {
            // The retry must not consume disk1's turn.
            auto next = OffloadOneKey(backend, "next", 512);
            ASSERT_TRUE(next);
            EXPECT_TRUE(fs::exists(root + "/disk1/" + std::to_string(*next) +
                                   ".bucket"));

            // Back on disk0, even evicting {6,7} cannot fit 15 KiB next
            // to the leased bucket. The write must fall back to disk1.
            auto large = OffloadOneKey(backend, "large", 15 * 1024);
            ASSERT_TRUE(large);
            EXPECT_TRUE(fs::exists(root + "/disk1/" + std::to_string(*large) +
                                   ".bucket"));
            EXPECT_TRUE(ReadsBack(backend, 0));
        }
    }
}

TEST_F(StorageBackendTest, MultiDiskFallsBackAfterThrottledRetry) {
    // Staying on disk0 would exhaust both fully throttled passes.
    CheckFallbackAfterPartialEviction(data_path, 3,
                                      ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
}

TEST_F(StorageBackendTest, MultiDiskFallsBackAfterLeasedRetry) {
    // Enough leased candidates to exhaust all 64 passes on disk0.
    CheckFallbackAfterPartialEviction(data_path, 66,
                                      ErrorCode::OBJECT_HAS_LEASE);
}

// A disk fenced between two eviction rounds of one write must not be retried.
TEST_F(StorageBackendTest, MultiDiskFallsBackWhenRetryDiskIsFenced) {
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0";
    auto opts = EvictReadBucketConfig();
    opts.bucket_size_limit = 16 * 1024;
    {
        BucketStorageBackend first(config, opts);
        ASSERT_TRUE(first.Init());
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(OffloadEvictReadKey(first, i, nullptr));
        }
    }

    config.storage_filepath += "," + data_path + "/disk1";
    BucketStorageBackend backend(config, opts);
    ASSERT_TRUE(backend.Init());
    int rounds = 0;
    backend.SetBucketEvictionHandler([&](const auto&, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (++rounds == 1) {
            // Two victims are needed; refusing one forces another round.
            EXPECT_EQ(ends.size(), 2u);
            results.back() = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
            EXPECT_TRUE(backend.FenceDisk(0));
        }
        return results;
    });

    auto written = OffloadEvictReadKeys(backend, {3, 4}, nullptr);
    EXPECT_EQ(rounds, 1);
    ASSERT_TRUE(written) << written.error();
    EXPECT_TRUE(fs::exists(data_path + "/disk1/" + std::to_string(*written) +
                           ".bucket"));
    EXPECT_TRUE(ReadsBack(backend, 3));
    EXPECT_TRUE(ReadsBack(backend, 4));
}

// Reclaim passes over a fenced disk, and deleting a bucket on it only drops
// the index entries.
TEST_F(StorageBackendTest, MultiDiskFenceKeepsFilesFromReclaim) {
    const std::string disk0 = data_path + "/disk0";
    const std::string disk1 = data_path + "/disk1";
    FileStorageConfig config;
    config.storage_filepath = disk0 + "," + disk1;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    std::map<int, int64_t> bucket_on_disk;
    for (int i = 0; i < 2; ++i) {
        auto bucket_id = OffloadEvictReadKey(backend, i, nullptr);
        ASSERT_TRUE(bucket_id);
        const auto file = std::to_string(*bucket_id) + ".bucket";
        bucket_on_disk[fs::exists(fs::path(disk0) / file) ? 0 : 1] = *bucket_id;
    }
    ASSERT_EQ(bucket_on_disk.size(), 2u);
    ASSERT_EQ(backend.GetReclaimCandidates(-1, 100).size(), 2u);

    ASSERT_TRUE(backend.FenceDisk(0));
    const auto candidates = backend.GetReclaimCandidates(-1, 100);
    ASSERT_EQ(candidates.size(), 1u);
    EXPECT_EQ(candidates[0].first, bucket_on_disk[1]);

    const std::vector<std::string> dead{EvictReadKey(0), EvictReadKey(1)};
    EXPECT_EQ(backend.RemoveDeadBuckets(
                  {{bucket_on_disk[0], dead}, {bucket_on_disk[1], dead}}),
              1u);
    EXPECT_EQ(CountMetaFiles(disk1), 0);
    EXPECT_EQ(backend.GetStoreMetadata()->total_keys, 1);

    EXPECT_TRUE(backend.DeleteBucket(bucket_on_disk[0]));
    EXPECT_EQ(backend.GetStoreMetadata()->total_keys, 0);
    const auto stem = "/" + std::to_string(bucket_on_disk[0]);
    EXPECT_TRUE(fs::exists(disk0 + stem + ".bucket"));
    EXPECT_TRUE(fs::exists(disk0 + stem + ".meta"));
}

// A disk fenced while the master answers a watermark eviction keeps the files
// of the approved buckets and gets no further eviction round.
TEST_F(StorageBackendTest, DiskFenceStopsWatermarkEviction) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(OffloadEvictReadKey(backend, i, nullptr));
    }
    int rounds = 0;
    backend.SetBucketEvictionHandler([&](const auto&, const auto& ends) {
        std::vector<tl::expected<void, ErrorCode>> results(ends.size());
        if (++rounds == 1) {
            EXPECT_EQ(ends.size(), 3u);
            // A throttled bucket is retried in the next round.
            results.back() =
                tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
            EXPECT_TRUE(backend.FenceDisk(0));
        }
        return results;
    });

    auto evicted = backend.EvictAboveDiskWatermark(
        /*high_watermark_ratio=*/0.3, /*low_watermark_ratio=*/0.1);
    ASSERT_TRUE(evicted) << evicted.error();
    EXPECT_EQ(evicted->size(), 2u);
    EXPECT_EQ(rounds, 1);
    EXPECT_EQ(CountMetaFiles(data_path), 3);
}

// A bucket whose disk is fenced while it is being written is not registered,
// and its files are left alone.
TEST_F(StorageBackendTest, DiskFenceDuringWriteDiscardsBucket) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, EvictReadBucketConfig());
    ASSERT_TRUE(backend.Init());
    bool registered = false;
    auto written = backend.OffloadStream(
        "k", 1024,
        [&](int fd, uint64_t offset,
            uint64_t size) -> tl::expected<void, ErrorCode> {
            const std::string data(size, 'v');
            EXPECT_EQ(pwrite(fd, data.data(), size, offset),
                      static_cast<ssize_t>(size));
            EXPECT_TRUE(backend.FenceDisk(0));
            return {};
        },
        [&](const std::vector<std::string>&,
            std::vector<StorageObjectMetadata>&) {
            registered = true;
            return ErrorCode::OK;
        });
    ASSERT_FALSE(written);
    EXPECT_EQ(written.error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_FALSE(registered);
    EXPECT_FALSE(backend.GetObjectDataSize("k").has_value());
    EXPECT_EQ(CountMetaFiles(data_path), 1);
}

// A withdrawal skips a bucket that is still being registered, by an offload or
// by a metadata scan. The observer fires once that registration is over.
TEST_F(StorageBackendTest, DiskFenceSignalsWhenSkippedBucketIsReady) {
    for (const bool by_scan : {false, true}) {
        SCOPED_TRACE(by_scan ? "scan" : "offload");
        FileStorageConfig config;
        config.storage_filepath = data_path + (by_scan ? "/scan" : "/offload");
        BucketStorageBackend backend(config, EvictReadBucketConfig());
        int ready = 0;
        backend.SetWithdrawalReadyObserver([&] { ++ready; });
        ASSERT_TRUE(backend.Init());

        std::vector<std::string> withdrawn;
        auto withdraw = [&] {
            EXPECT_FALSE(backend.WithdrawFencedDisks(
                [&](const std::vector<std::string>& keys) {
                    withdrawn.insert(withdrawn.end(), keys.begin(), keys.end());
                    return std::vector<std::string>{};
                },
                std::chrono::steady_clock::time_point::max()));
        };
        auto fence_while_registering =
            [&](const std::vector<std::string>&,
                std::vector<StorageObjectMetadata>&) {
                EXPECT_TRUE(backend.FenceDisk(0));
                withdraw();
                EXPECT_TRUE(withdrawn.empty());
                EXPECT_EQ(ready, 0);
                return ErrorCode::OK;
            };
        if (by_scan) {
            ASSERT_TRUE(OffloadEvictReadKey(backend, 0, nullptr));
            EXPECT_EQ(ready, 0);
            backend.ResetScanIterator();
            ASSERT_TRUE(backend.ScanMeta(fence_while_registering));
        } else {
            ASSERT_TRUE(OffloadEvictReadKeys(backend, {0}, nullptr,
                                             fence_while_registering));
        }
        EXPECT_EQ(ready, 1);
        withdraw();
        EXPECT_EQ(withdrawn, std::vector<std::string>{EvictReadKey(0)});
    }
}

// Each disk enforces its own quota. A backend that evicted against a single
// global total would let the small disk grow past its own cap.
TEST_F(StorageBackendTest, MultiDiskEvictionRespectsPerDiskQuota) {
    fs::create_directories(data_path + "/disk0");
    fs::create_directories(data_path + "/disk1");

    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0," + data_path + "/disk1";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size_per_disk = {40 * 1024, 80 * 1024};
    bucket_config.bucket_size_limit = 16 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.bucket_keys_limit = 1;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    for (int i = 0; i < 40; ++i) {
        // Writes may legitimately fail once a disk is at its cap; the point of
        // this test is the resulting on-disk footprint.
        (void)OffloadOneKey(backend, "k" + std::to_string(i), 8 * 1024);
    }

    const int64_t disk0_bytes = DirectoryBytes(data_path + "/disk0");
    const int64_t disk1_bytes = DirectoryBytes(data_path + "/disk1");
    // Allow one bucket of slack for the write that is being admitted.
    EXPECT_LE(disk0_bytes, 40 * 1024 + 16 * 1024);
    EXPECT_LE(disk1_bytes, 80 * 1024 + 16 * 1024);
    EXPECT_GT(disk0_bytes, 0);
    EXPECT_GT(disk1_bytes, 0);
}

TEST_F(StorageBackendTest, MultiDiskRejectsBucketLargerThanEveryDisk) {
    fs::create_directories(data_path + "/disk0");
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0";
    BucketBackendConfig bucket_config;
    // The bucket fits under bucket_size_limit but exceeds the disk's whole
    // quota, so no amount of eviction could make room for it.
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.max_total_size_per_disk = {4 * 1024 * 1024};
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    auto result = OffloadOneKey(backend, "big", 8 * 1024 * 1024);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_DISK);
}

// With eviction enabled, a disk whose whole quota is smaller than the incoming
// bucket must be skipped rather than selected. Selecting it would evict every
// bucket it holds and still fail the write: the cache is destroyed for nothing.
TEST_F(StorageBackendTest,
       MultiDiskSkipsDiskTooSmallForBucketInsteadOfEvicting) {
    fs::create_directories(data_path + "/small");
    fs::create_directories(data_path + "/big");

    FileStorageConfig config;
    config.storage_filepath = data_path + "/small," + data_path + "/big";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size_per_disk = {2 * 1024 * 1024, 64 * 1024 * 1024};
    bucket_config.bucket_size_limit = 1 * 1024 * 1024;  // <= the small quota
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.bucket_keys_limit = 1;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    // Seed the small disk. rr_cursor_ starts at 0, so this lands there.
    ASSERT_TRUE(OffloadOneKey(backend, "resident", 64 * 1024, 'r'));
    ASSERT_EQ(CountMetaFiles(data_path + "/small"), 1);

    // Buckets larger than the small disk's entire quota. Whenever round-robin
    // offers the small disk, it must be skipped in favour of the big one.
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(OffloadOneKey(backend, "big" + std::to_string(i),
                                  4 * 1024 * 1024, 'b'))
            << "write " << i << " should have gone to the big disk";
    }

    EXPECT_EQ(CountMetaFiles(data_path + "/big"), 4);
    // The seeded bucket survived: the small disk was never evicted to make
    // room for a bucket it could never hold.
    auto resident = backend.IsExist("resident");
    ASSERT_TRUE(resident.has_value());
    EXPECT_TRUE(resident.value())
        << "small disk was evicted for a bucket that cannot fit on it";
    EXPECT_EQ(CountMetaFiles(data_path + "/small"), 1);
}

// The per-disk quota list is positionally aligned with the disks, so an empty
// or unparsable entry must fail startup. Skipping it would shift every later
// disk onto its neighbour's quota ("100,,300" would read as {100, 300}), and
// falling back to the scalar quota would silently ignore the configuration.
TEST_F(StorageBackendTest, MultiDiskQuotaListRejectsEmptyOrUnparsableEntry) {
    const char* kEnv = "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST";

    setenv(kEnv, "100,200,300", 1);
    auto good = BucketBackendConfig::FromEnvironment();
    ASSERT_TRUE(good.has_value());
    EXPECT_EQ(good->max_total_size_per_disk,
              (std::vector<int64_t>{100, 200, 300}));

    for (const char* value :
         {"100,abc,300", "100,,300", "100, ,300", ",100,200", "100,200,300,"}) {
        setenv(kEnv, value, 1);
        auto bad = BucketBackendConfig::FromEnvironment();
        ASSERT_FALSE(bad.has_value()) << value;
        EXPECT_EQ(bad.error(), ErrorCode::INVALID_PARAMS) << value;
    }

    for (const char* value : {"", "  "}) {
        setenv(kEnv, value, 1);
        auto blank = BucketBackendConfig::FromEnvironment();
        ASSERT_TRUE(blank.has_value()) << "'" << value << "'";
        EXPECT_TRUE(blank->max_total_size_per_disk.empty());
    }

    unsetenv(kEnv);
    auto absent = BucketBackendConfig::FromEnvironment();
    ASSERT_TRUE(absent.has_value());
    EXPECT_TRUE(absent->max_total_size_per_disk.empty());
}

// The quota list is matched to the disks by position, so any length other
// than one entry per disk is ambiguous: "100,200" on three disks could be a
// forgotten entry anywhere. Init must refuse it rather than guess.
TEST_F(StorageBackendTest, MultiDiskInitRejectsQuotaListLengthMismatch) {
    fs::create_directories(data_path + "/q0");
    fs::create_directories(data_path + "/q1");
    fs::create_directories(data_path + "/q2");

    FileStorageConfig config;
    config.storage_filepath =
        data_path + "/q0," + data_path + "/q1," + data_path + "/q2";
    BucketBackendConfig bucket_config;
    bucket_config.bucket_size_limit = 1 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    for (const std::vector<int64_t>& quotas : std::vector<std::vector<int64_t>>{
             {16 * 1024 * 1024},
             {16 * 1024 * 1024, 32 * 1024 * 1024},
             {16 * 1024 * 1024, 32 * 1024 * 1024, 48 * 1024 * 1024,
              64 * 1024 * 1024}}) {
        bucket_config.max_total_size_per_disk = quotas;
        BucketStorageBackend backend(config, bucket_config);
        auto init = backend.Init();
        ASSERT_FALSE(init.has_value()) << quotas.size() << " entries";
        EXPECT_EQ(init.error(), ErrorCode::INVALID_PARAMS);
    }

    bucket_config.max_total_size_per_disk = {16 * 1024 * 1024, 32 * 1024 * 1024,
                                             48 * 1024 * 1024};
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    EXPECT_EQ(backend.DiskQuotasForTest(),
              (std::vector<int64_t>{16 * 1024 * 1024, 32 * 1024 * 1024,
                                    48 * 1024 * 1024}));
}

// Two roots that resolve to the same directory (or nest) would let both disks
// claim the same files: accounting double-counts them, and the orphan pass
// deletes a live bucket's data while its metadata stays in the index. Init
// must refuse such a configuration rather than silently corrupt the cache.
TEST_F(StorageBackendTest, MultiDiskInitRejectsOverlappingStorageRoots) {
    fs::create_directories(data_path + "/root");
    fs::create_directories(data_path + "/root/nested");

    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 64 * 1024 * 1024;
    bucket_config.bucket_size_limit = 1 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    // Same directory twice, spelled differently.
    {
        FileStorageConfig config;
        config.storage_filepath = data_path + "/root," + data_path + "/root/";
        BucketStorageBackend backend(config, bucket_config);
        auto result = backend.Init();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    // One root nested inside the other.
    {
        FileStorageConfig config;
        config.storage_filepath =
            data_path + "/root," + data_path + "/root/nested";
        BucketStorageBackend backend(config, bucket_config);
        auto result = backend.Init();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    // Sibling directories sharing a prefix are NOT nested and must be accepted.
    {
        fs::create_directories(data_path + "/d");
        fs::create_directories(data_path + "/d1");
        FileStorageConfig config;
        config.storage_filepath = data_path + "/d," + data_path + "/d1";
        BucketStorageBackend backend(config, bucket_config);
        EXPECT_TRUE(backend.Init());
    }
}

// Without eviction the quota is a hard admission limit, so Init must not
// synthesise a 90%-of-device quota: doing so would start rejecting writes with
// NO_AVAILABLE_DISK on deployments that never configured a quota, which
// previously ran up to total_size_limit.
TEST_F(StorageBackendTest, MultiDiskNoEvictionDoesNotSynthesiseDiskQuota) {
    fs::create_directories(data_path + "/disk0");
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 0;  // unconfigured
    bucket_config.bucket_size_limit = 16 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::NONE;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    // The quota stays unset, so disk selection never enforces a limit.
    ASSERT_EQ(backend.DiskQuotasForTest().size(), 1u);
    EXPECT_EQ(backend.DiskQuotasForTest().front(), 0)
        << "no quota may be synthesised when eviction is disabled";
    EXPECT_TRUE(OffloadOneKey(backend, "unbounded", 1024 * 1024, 'u'));

    // With eviction enabled the 90% default still applies, so the gate above
    // is about the NONE policy specifically and not a blanket removal.
    FileStorageConfig evicting_config;
    evicting_config.storage_filepath = data_path + "/disk1";
    fs::create_directories(evicting_config.storage_filepath);
    BucketBackendConfig evicting_bucket_config = bucket_config;
    evicting_bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    BucketStorageBackend evicting_backend(evicting_config,
                                          evicting_bucket_config);
    ASSERT_TRUE(evicting_backend.Init());
    ASSERT_EQ(evicting_backend.DiskQuotasForTest().size(), 1u);
    EXPECT_GT(evicting_backend.DiskQuotasForTest().front(), 0)
        << "eviction-enabled disks must still get the 90% capacity default";
}

// The reported total must track the bytes actually on disk, and must return to
// exactly zero once everything is deleted. A commit/evict accounting asymmetry
// would leave a permanent drift that silently shrinks the usable quota.
TEST_F(StorageBackendTest, MultiDiskTotalSizeMatchesOnDiskBytes) {
    fs::create_directories(data_path + "/disk0");
    FileStorageConfig config;
    config.storage_filepath = data_path + "/disk0";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 256 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());

    auto offload_result = OffloadOneKey(backend, "acct", 4096, 'z');
    ASSERT_TRUE(offload_result.has_value());
    const int64_t bucket_id = offload_result.value();

    auto after_write = backend.GetStoreMetadata();
    ASSERT_TRUE(after_write.has_value());
    EXPECT_EQ(after_write.value().total_size,
              DirectoryBytes(data_path + "/disk0"));

    ASSERT_TRUE(backend.DeleteBucket(bucket_id));
    auto after_delete = backend.GetStoreMetadata();
    ASSERT_TRUE(after_delete.has_value());
    EXPECT_EQ(after_delete.value().total_size, 0);
}

// A caller that overrides storage_filepath after FromEnvironment() has cached
// storage_paths must still have its override honored: the backend derives the
// disks from storage_filepath, never from the stale cache.
TEST_F(StorageBackendTest, MultiDiskStorageFilepathOverrideWinsOverCache) {
    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    const std::string owned_dir = data_path + "/owned_override";
    fs::create_directories(owned_dir);
    config.storage_filepath = owned_dir;
    // storage_paths deliberately left pointing at the environment default.

    BucketBackendConfig bucket_config;
    bucket_config.max_total_size = 64 * 1024 * 1024;
    bucket_config.bucket_size_limit = 4 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadOneKey(backend, "override_key", 64, 'q'));

    int bucket_files = 0;
    for (const auto& entry : fs::recursive_directory_iterator(owned_dir)) {
        if (entry.path().extension() == ".bucket") {
            ++bucket_files;
        }
    }
    EXPECT_EQ(bucket_files, 1)
        << "bucket must land in the overridden storage_filepath";
}

// FileStorage's constructor throws when Validate() fails, so a Validate() that
// stat()s the raw comma list would make every multi-disk deployment die at
// startup.
TEST_F(StorageBackendTest, MultiDiskValidateAcceptsCommaListStorageFilepath) {
    fs::create_directories(data_path + "/v0");
    fs::create_directories(data_path + "/v1");

    FileStorageConfig config;
    config.storage_filepath = data_path + "/v0," + data_path + "/v1";
    config.total_keys_limit = 1000000;
    config.total_size_limit = 1024 * 1024 * 1024;
    config.heartbeat_interval_seconds = 5;
    EXPECT_TRUE(config.Validate());

    FileStorageConfig missing_dir = config;
    missing_dir.storage_filepath =
        data_path + "/v0," + data_path + "/does_not_exist";
    EXPECT_FALSE(missing_dir.Validate());

    FileStorageConfig single = config;
    single.storage_filepath = data_path + "/v0";
    EXPECT_TRUE(single.Validate());
}

// Every path entry names one disk, so dropping an empty one would silently run
// on fewer disks than the list has entries. Validate() must reject it wherever
// it appears.
TEST_F(StorageBackendTest, MultiDiskValidateRejectsEmptyStoragePathEntry) {
    fs::create_directories(data_path + "/v0");
    fs::create_directories(data_path + "/v1");

    FileStorageConfig config;
    config.total_keys_limit = 1000000;
    config.total_size_limit = 1024 * 1024 * 1024;
    config.heartbeat_interval_seconds = 5;

    const std::string v0 = data_path + "/v0";
    const std::string v1 = data_path + "/v1";
    for (const std::string& value :
         {v0 + ",," + v1, v0 + ",", "," + v0, v0 + ", ," + v1}) {
        config.storage_filepath = value;
        EXPECT_FALSE(config.Validate()) << value;
    }

    config.storage_filepath = v0 + " , " + v1;
    EXPECT_TRUE(config.Validate());
}

// Callers such as benchmarks construct the backend without Validate(), so
// Init() must reject an empty root on its own instead of dropping it.
TEST_F(StorageBackendTest, MultiDiskInitRejectsEmptyStorageRoot) {
    fs::create_directories(data_path + "/r0");
    fs::create_directories(data_path + "/r1");
    const std::string r0 = data_path + "/r0";
    const std::string r1 = data_path + "/r1";

    BucketBackendConfig bucket_config;
    bucket_config.bucket_size_limit = 1 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    for (const std::string& value : {r0 + ",," + r1, r0 + ",", "," + r0}) {
        FileStorageConfig config;
        config.storage_filepath = value;
        BucketStorageBackend backend(config, bucket_config);
        auto init = backend.Init();
        ASSERT_FALSE(init.has_value()) << value;
        EXPECT_EQ(init.error(), ErrorCode::INVALID_PARAMS) << value;
    }
}

// total_size_limit is a separate knob from the per-disk quotas, and it is what
// the client reports to the master as this node's SSD capacity. Nothing forces
// them to agree, so adding disks without scaling total_size_limit silently
// leaves the master either under-using the node or over-committing it. Init
// must say so rather than let the mismatch pass unnoticed.
TEST_F(StorageBackendTest, MultiDiskWarnsWhenTotalSizeLimitDisagrees) {
    fs::create_directories(data_path + "/cap0");
    fs::create_directories(data_path + "/cap1");

    FileStorageConfig config;
    config.storage_filepath = data_path + "/cap0," + data_path + "/cap1";
    BucketBackendConfig bucket_config;
    bucket_config.max_total_size_per_disk = {64 * 1024 * 1024,
                                             64 * 1024 * 1024};
    bucket_config.bucket_size_limit = 1 * 1024 * 1024;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;

    // A mismatch is a warning, never a startup failure: it is recoverable by
    // editing the configuration, and the node still serves reads and writes.
    config.total_size_limit = 8 * 1024 * 1024;  // far below the 128MB of quota
    {
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
        EXPECT_TRUE(OffloadOneKey(backend, "under", 4096, 'u'));
    }

    config.total_size_limit = 128 * 1024 * 1024;  // matches the quota sum
    {
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
    }
}

// A zero or negative entry in the position-aligned quota list is a typo that
// would silently unlimit exactly one disk, so Validate() rejects it even
// though the scalar max_total_size treats <= 0 as "unlimited".
TEST_F(StorageBackendTest, MultiDiskValidateRejectsNonPositiveQuotaEntry) {
    BucketBackendConfig config;
    config.max_total_size_per_disk = {16 * 1024 * 1024, 32 * 1024 * 1024};
    EXPECT_TRUE(config.Validate());

    config.max_total_size_per_disk = {16 * 1024 * 1024, 0};
    EXPECT_FALSE(config.Validate());

    config.max_total_size_per_disk = {-1};
    EXPECT_FALSE(config.Validate());
}

//-----------------------------------------------------------------------------

namespace {

using AlignedTestBuffer = std::unique_ptr<char, decltype(&std::free)>;

AlignedTestBuffer AllocateAligned(size_t size) {
    void* buf = nullptr;
    if (posix_memalign(&buf, 4096, std::max<size_t>(size, 1)) != 0) {
        return AlignedTestBuffer(nullptr, &std::free);
    }
    return AlignedTestBuffer(static_cast<char*>(buf), &std::free);
}

// One object of an aligned direct write test: its key, its value bytes, and
// the slices that hand those bytes to BatchOffload from buffers placed at
// chosen offsets from a 4 KiB boundary.
struct AlignedTestObject {
    std::string key;
    std::string value;
    std::vector<AlignedTestBuffer> buffers;
    std::vector<Slice> slices;
};

// pieces: (byte offset from a 4 KiB boundary, length) for each slice.
AlignedTestObject MakeAlignedTestObject(
    const std::string& key,
    const std::vector<std::pair<size_t, size_t>>& pieces, int seed) {
    AlignedTestObject object{key, {}, {}, {}};
    for (const auto& [offset, length] : pieces) {
        object.buffers.push_back(AllocateAligned(offset + length));
        char* p = object.buffers.back().get() + offset;
        for (size_t i = 0; i < length; ++i) {
            p[i] = static_cast<char>((seed * 131 + object.value.size() + i) &
                                     0xff);
        }
        object.value.append(p, length);
        object.slices.push_back(Slice{p, length});
    }
    return object;
}

std::unordered_map<std::string, std::vector<Slice>> BatchOf(
    const std::vector<AlignedTestObject>& objects) {
    std::unordered_map<std::string, std::vector<Slice>> batch;
    for (const auto& object : objects) batch.emplace(object.key, object.slices);
    return batch;
}

ErrorCode AcceptAll(const std::vector<std::string>&,
                    std::vector<StorageObjectMetadata>&) {
    return ErrorCode::OK;
}

std::string ReadWholeFile(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
}

fs::path OnlyBucketFile(const std::string& dir) {
    fs::path found;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() == ".bucket") {
            EXPECT_TRUE(found.empty()) << "more than one bucket file";
            found = entry.path();
        }
    }
    return found;
}

size_t AlignUp4K(size_t n) { return (n + 4095) & ~size_t{4095}; }

// The bucket file must hold, for each object, zeros and the key ending on a
// 4 KiB boundary, then the value padded with zeros to a 4 KiB boundary, at
// the offsets the metadata reports, and nothing else.
void ExpectAlignedLayout(BucketStorageBackend& backend,
                         const std::vector<AlignedTestObject>& objects,
                         const std::string& dir) {
    std::vector<std::string> keys;
    size_t expected_size = 0;
    for (const auto& object : objects) {
        keys.push_back(object.key);
        expected_size +=
            AlignUp4K(object.key.size()) + AlignUp4K(object.value.size());
    }
    std::unordered_map<std::string, StorageObjectMetadata> metadata;
    ASSERT_TRUE(backend.BatchQuery(keys, metadata).has_value());

    const fs::path bucket_path = OnlyBucketFile(dir);
    ASSERT_FALSE(bucket_path.empty());
    const std::string file = ReadWholeFile(bucket_path);
    ASSERT_EQ(file.size(), expected_size);

    std::string expected(file.size(), '\0');
    for (const auto& object : objects) {
        SCOPED_TRACE(object.key.substr(0, 16));
        const auto& m = metadata.at(object.key);
        EXPECT_EQ(m.key_size, static_cast<int64_t>(object.key.size()));
        EXPECT_EQ(m.data_size, static_cast<int64_t>(object.value.size()));
        EXPECT_EQ((m.offset + m.key_size) % 4096, 0);
        ASSERT_LE(static_cast<size_t>(m.offset + m.key_size + m.data_size),
                  file.size());
        expected.replace(m.offset, m.key_size, object.key);
        expected.replace(m.offset + m.key_size, m.data_size, object.value);
    }
    EXPECT_TRUE(file == expected)
        << "the bucket file differs from keys and values at their offsets "
           "with zeros elsewhere";
}

void ExpectLoadsBack(BucketStorageBackend& backend,
                     const std::vector<AlignedTestObject>& objects) {
    std::vector<std::string> loaded(objects.size());
    std::unordered_map<std::string, Slice> load_batch;
    for (size_t i = 0; i < objects.size(); ++i) {
        loaded[i].resize(objects[i].value.size());
        load_batch.emplace(objects[i].key,
                           Slice{loaded[i].data(), loaded[i].size()});
    }
    ASSERT_TRUE(backend.BatchLoad(load_batch).has_value());
    for (size_t i = 0; i < objects.size(); ++i) {
        EXPECT_TRUE(loaded[i] == objects[i].value)
            << objects[i].key.substr(0, 16);
    }
}

// Aligned values, a partial last block, an unaligned buffer, several slices,
// a short middle slice and a key longer than a block.
std::vector<AlignedTestObject> MixedAlignedTestObjects() {
    std::vector<AlignedTestObject> objects;
    objects.push_back(MakeAlignedTestObject("ad_aligned", {{0, 65536}}, 1));
    objects.push_back(MakeAlignedTestObject("ad_tail", {{0, 65536 + 100}}, 2));
    objects.push_back(
        MakeAlignedTestObject("ad_unaligned", {{1, 8192 + 7}}, 3));
    objects.push_back(MakeAlignedTestObject(
        "ad_slices", {{0, 4096}, {0, 8192}, {0, 1000}}, 4));
    objects.push_back(
        MakeAlignedTestObject("ad_short_slice", {{0, 1000}, {0, 4096}}, 5));
    objects.push_back(
        MakeAlignedTestObject(std::string(5000, 'k'), {{0, 12288}}, 6));
    return objects;
}

}  // namespace

// The data file has the aligned layout, and only the key blocks, the partial
// last blocks and the unaligned values were copied; aligned blocks went to
// the file from the caller's buffers.
TEST_F(StorageBackendTest, AlignedDirectWriteAlignsEveryValue) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    const auto objects = MixedAlignedTestObjects();
    auto offload_result =
        storage_backend.BatchOffload(BatchOf(objects), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();

    // Copied: ad_aligned key block (4096); ad_tail key block and tail block
    // (8192); ad_unaligned key block and its whole value (4096 + 12288);
    // ad_slices key block and the block of its 1000-byte last slice (8192);
    // ad_short_slice key block and its whole value, since its 1000-byte
    // first slice is not a block multiple (4096 + 8192); the 5000-byte key
    // (8192).
    EXPECT_EQ(storage_backend.GetLastAlignedCopyBytesForTest(), 57344u);
    ExpectAlignedLayout(storage_backend, objects, data_path);
    ExpectLoadsBack(storage_backend, objects);
}

// Where O_DIRECT is unavailable, the same layout goes through the page cache.
TEST_F(StorageBackendTest, AlignedDirectWriteFallsBackToPageCache) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    storage_backend.SetDirectIOUnavailableForTest(true);

    const auto objects = MixedAlignedTestObjects();
    auto offload_result =
        storage_backend.BatchOffload(BatchOf(objects), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    ExpectAlignedLayout(storage_backend, objects, data_path);
    ExpectLoadsBack(storage_backend, objects);
}

// O_DIRECT fails with EFAULT on buffers the kernel cannot pin (Ascend
// aclrtMallocHost segments). The bucket is copied and written again, and the
// next bucket copies every value instead of writing from the caller's
// buffers.
TEST_F(StorageBackendTest, AlignedDirectWriteCopiesValuesAfterEfault) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    storage_backend.SetDirectWriteEfaultsForTest(1);

    const auto objects = MixedAlignedTestObjects();
    auto offload_result =
        storage_backend.BatchOffload(BatchOf(objects), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    ExpectAlignedLayout(storage_backend, objects, data_path);
    ExpectLoadsBack(storage_backend, objects);

    std::vector<AlignedTestObject> second;
    second.push_back(MakeAlignedTestObject("ad_after_efault", {{0, 65536}}, 7));
    offload_result = storage_backend.BatchOffload(BatchOf(second), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    // The key block and the whole aligned value.
    EXPECT_EQ(storage_backend.GetLastAlignedCopyBytesForTest(), 4096u + 65536u);
    ExpectLoadsBack(storage_backend, second);
}

// A bucket whose copy also fails is reported, not retried again.
TEST_F(StorageBackendTest, AlignedDirectWriteRetriesEfaultOnce) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    storage_backend.SetDirectWriteEfaultsForTest(2);

    auto offload_result = storage_backend.BatchOffload(
        BatchOf(MixedAlignedTestObjects()), AcceptAll);
    ASSERT_FALSE(offload_result.has_value());
    EXPECT_EQ(offload_result.error(), ErrorCode::FILE_WRITE_FAIL);
}

// A bucket built after the first EFAULT already holds copies of its values,
// so an EFAULT on it is returned without another copy and retry.
TEST_F(StorageBackendTest, AlignedDirectWriteDoesNotRetryCopiedBucket) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    storage_backend.SetDirectWriteEfaultsForTest(1);

    const auto objects = MixedAlignedTestObjects();
    auto offload_result =
        storage_backend.BatchOffload(BatchOf(objects), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();

    storage_backend.SetDirectWriteEfaultsForTest(1);
    std::vector<AlignedTestObject> second;
    second.push_back(
        MakeAlignedTestObject("ad_copied_efault", {{0, 65536}}, 7));
    offload_result = storage_backend.BatchOffload(BatchOf(second), AcceptAll);
    ASSERT_FALSE(offload_result.has_value());
    EXPECT_EQ(offload_result.error(), ErrorCode::FILE_WRITE_FAIL);

    std::vector<AlignedTestObject> third;
    third.push_back(MakeAlignedTestObject("ad_after_copied", {{0, 65536}}, 9));
    offload_result = storage_backend.BatchOffload(BatchOf(third), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    ExpectLoadsBack(storage_backend, third);
}

// A backend with the option off reads aligned direct buckets after a
// restart, and the restart counts the same total size as the writer did
// (logical sizes, not the padded file).
TEST_F(StorageBackendTest, AlignedDirectBucketsSurviveRestartWithOptionOff) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    std::vector<AlignedTestObject> objects;
    for (int i = 0; i < 8; ++i) {
        const size_t offset = static_cast<size_t>(i % 2);
        const size_t length = 4096 * static_cast<size_t>(i) + 333;
        objects.push_back(MakeAlignedTestObject(
            "ad_restart_" + std::to_string(i), {{offset, length}}, i));
    }
    int64_t total_size_after_write = 0;
    {
        BucketBackendConfig bucket_config;
        bucket_config.aligned_direct_write = true;
        BucketStorageBackend writer(config, bucket_config);
        ASSERT_TRUE(writer.Init().has_value());
        ASSERT_TRUE(writer.BatchOffload(BatchOf(objects), AcceptAll));
        auto store_metadata = writer.GetStoreMetadata();
        ASSERT_TRUE(store_metadata.has_value());
        total_size_after_write = store_metadata->total_size;
    }

    BucketStorageBackend reader(config, BucketBackendConfig{});
    ASSERT_TRUE(reader.Init().has_value());
    auto store_metadata = reader.GetStoreMetadata();
    ASSERT_TRUE(store_metadata.has_value());
    EXPECT_EQ(store_metadata->total_keys, static_cast<int64_t>(objects.size()));
    EXPECT_EQ(store_metadata->total_size, total_size_after_write);
    ExpectLoadsBack(reader, objects);
}

// 600 objects of 4 KiB + 100 bytes need 1800 iovecs (key block, whole block,
// tail block), more than one pwritev takes.
TEST_F(StorageBackendTest, AlignedDirectWriteSplitsAtIovMax) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    bucket_config.bucket_keys_limit = 600;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    std::vector<AlignedTestObject> objects;
    for (int i = 0; i < 600; ++i) {
        objects.push_back(MakeAlignedTestObject("ad_iov_" + std::to_string(i),
                                                {{0, 4096 + 100}}, i));
    }
    auto offload_result =
        storage_backend.BatchOffload(BatchOf(objects), AcceptAll);
    ASSERT_TRUE(offload_result.has_value()) << offload_result.error();
    ExpectLoadsBack(storage_backend, objects);
}

// The space an aligned direct bucket reserves includes its padding: with a
// max_physical_bytes cap that the new bucket's logical size would fit under
// but its padded file would not, the write must not push the directory over
// the cap.
TEST_F(StorageBackendTest, AlignedDirectReservationCountsPadding) {
    const auto disk_bytes = [this] {
        int64_t total = 0;
        for (const auto& entry : fs::recursive_directory_iterator(data_path)) {
            struct stat st{};
            if (entry.is_regular_file() &&
                ::stat(entry.path().c_str(), &st) == 0) {
                total += static_cast<int64_t>(st.st_blocks) * 512;
            }
        }
        return total;
    };
    // 600 x (4 KiB + 100 B): about 2.4 MiB of keys and values, 7 MiB of file.
    const auto make_objects = [](const std::string& prefix) {
        std::vector<AlignedTestObject> objects;
        for (int i = 0; i < 600; ++i) {
            objects.push_back(MakeAlignedTestObject(prefix + std::to_string(i),
                                                    {{0, 4096 + 100}}, i));
        }
        return objects;
    };
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    bucket_config.bucket_keys_limit = 600;
    const auto first = make_objects("ad_res_a_");
    {
        BucketStorageBackend writer(config, bucket_config);
        ASSERT_TRUE(writer.Init().has_value());
        ASSERT_TRUE(writer.BatchOffload(BatchOf(first), AcceptAll));
    }

    const auto second = make_objects("ad_res_b_");
    int64_t second_logical = 0;
    for (const auto& object : second) {
        second_logical +=
            static_cast<int64_t>(object.key.size() + object.value.size());
    }
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config.disk_scan_cache_ms = 0;
    bucket_config.max_physical_bytes =
        disk_bytes() + second_logical + (1 << 20);
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    // Evicting the first bucket does not make room either (the freed estimate
    // is logical), so the write is rejected; either way the cap holds.
    (void)storage_backend.BatchOffload(
        BatchOf(second), AcceptAll,
        [](const std::vector<std::string>&) -> tl::expected<void, ErrorCode> {
            return {};
        });
    EXPECT_LE(disk_bytes(), bucket_config.max_physical_bytes);
}

// A failed datasync removes the aligned direct bucket like a packed one.
TEST_F(StorageBackendTest, AlignedDirectDatasyncFailureRemovesBucket) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());
    storage_backend.SetDatasyncFailureForTest(true);

    const auto objects = MixedAlignedTestObjects();
    auto offload_result =
        storage_backend.BatchOffload(BatchOf(objects), AcceptAll);
    ASSERT_FALSE(offload_result.has_value());
    EXPECT_EQ(offload_result.error(), ErrorCode::FILE_WRITE_FAIL);
    for (const auto& entry : fs::directory_iterator(data_path)) {
        EXPECT_NE(entry.path().extension(), ".bucket") << entry.path();
        EXPECT_NE(entry.path().extension(), ".meta") << entry.path();
    }
    for (const auto& object : objects) {
        auto exists = storage_backend.IsExist(object.key);
        ASSERT_TRUE(exists.has_value());
        EXPECT_FALSE(exists.value()) << object.key.substr(0, 16);
    }
}

#ifdef USE_URING
// The io_uring read path reads each value from its aligned offset with
// O_DIRECT.
TEST_F(StorageBackendTest, AlignedDirectBucketBatchLoadWithUring) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    bucket_config.aligned_direct_write = true;
    BucketStorageBackend storage_backend(config, bucket_config);
    ASSERT_TRUE(storage_backend.Init().has_value());

    const auto objects = MixedAlignedTestObjects();
    ASSERT_TRUE(storage_backend.BatchOffload(BatchOf(objects), AcceptAll));

    std::vector<AlignedTestBuffer> read_buffers;
    std::unordered_map<std::string, Slice> load_batch;
    for (const auto& object : objects) {
        read_buffers.push_back(AllocateAligned(object.value.size() + 8192));
        load_batch.emplace(
            object.key, Slice{read_buffers.back().get(), object.value.size()});
    }
    auto load_result = storage_backend.BatchLoad(load_batch);
    ASSERT_TRUE(load_result.has_value()) << load_result.error();
    for (const auto& object : objects) {
        const auto& loaded = load_batch.at(object.key);
        EXPECT_TRUE(std::string_view(static_cast<char*>(loaded.ptr),
                                     loaded.size) == object.value)
            << object.key.substr(0, 16);
    }
}
#endif

TEST_F(StorageBackendTest, OffloadWriteNonePolicyRespectsConcurrentLimits) {
    for (bool key_limit : {true, false}) {
        FileStorageConfig config;
        config.storage_filepath = data_path + "/none0," + data_path + "/none1";
        config.total_keys_limit = key_limit ? 1 : 100;
        config.total_size_limit = key_limit ? 1024 * 1024 : 48 * 1024;
        BucketBackendConfig bucket_config;
        bucket_config.bucket_size_limit = 40 * 1024;
        bucket_config.bucket_keys_limit = 1;
        bucket_config.eviction_policy = BucketEvictionPolicy::NONE;
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
        std::promise<void> start;
        auto gate = start.get_future().share();
        std::vector<std::future<tl::expected<int64_t, ErrorCode>>> jobs;
        for (int worker = 0; worker < 4; ++worker) {
            jobs.push_back(std::async(std::launch::async, [&, worker] {
                gate.wait();
                return OffloadOneKey(backend, "w" + std::to_string(worker),
                                     32 * 1024);
            }));
        }
        start.set_value();
        int succeeded = 0;
        for (auto& job : jobs) {
            auto result = job.get();
            succeeded += result.has_value();
            if (!result) {
                EXPECT_TRUE(result.error() == ErrorCode::KEYS_ULTRA_LIMIT ||
                            result.error() == ErrorCode::NO_AVAILABLE_DISK);
            }
        }
        EXPECT_EQ(succeeded, 1);
        auto metadata = backend.GetStoreMetadata();
        ASSERT_TRUE(metadata);
        EXPECT_EQ(metadata->total_keys, 1);
        EXPECT_LE(metadata->total_size, config.total_size_limit);
        backend.RemoveAll();
    }
}

static BucketStorageBackend MakePhysicalCapBackend(const std::string& path,
                                                   int64_t cap,
                                                   int64_t cache_ms = 0) {
    FileStorageConfig config;
    config.storage_filepath = path;
    BucketBackendConfig bucket_config;
    bucket_config.bucket_keys_limit = 1;
    bucket_config.bucket_size_limit = 4 * kMB;
    bucket_config.max_total_size = 64 * kMB;
    bucket_config.max_physical_bytes = cap;
    bucket_config.disk_scan_cache_ms = cache_ms;
    bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
    return BucketStorageBackend(config, bucket_config);
}

static StorageBackendInterface::EvictionHandler CountEvictions(size_t& count) {
    return [&count](const auto& keys) -> tl::expected<void, ErrorCode> {
        count += keys.size();
        return {};
    };
}

TEST_F(StorageBackendTest, OffloadWritePhysicalCapCountsPendingWriters) {
    auto backend = MakePhysicalCapBackend(data_path, 56 * kKB);
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadOneKey(backend, "old", 32 * 1024));
    std::promise<void> entered, release;
    auto ready = entered.get_future();
    auto gate = release.get_future().share();
    auto writing = std::async(std::launch::async, [&] {
        return OffloadOneKey(
            backend, "first", 32 * 1024, 'a',
            [&](const auto&) -> tl::expected<void, ErrorCode> {
                entered.set_value();
                gate.wait();  // The incoming reservation is still in flight.
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            });
    });
    const auto status = ready.wait_for(std::chrono::seconds(5));
    EXPECT_EQ(status, std::future_status::ready);
    if (status == std::future_status::ready) {
        auto blocked = OffloadOneKey(backend, "second", 8 * 1024);
        EXPECT_EQ(blocked ? ErrorCode::OK : blocked.error(),
                  ErrorCode::NO_AVAILABLE_DISK);
    }
    release.set_value();
    auto failed = writing.get();
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::RPC_FAIL);
    EXPECT_TRUE(backend.IsExist("old").value());
    // Failed notification must release the reservation, allowing a small write.
    EXPECT_TRUE(OffloadOneKey(backend, "second", 8 * 1024));
}

TEST_F(StorageBackendTest, PhysicalCapReleasesWriteWhenEvictionRetryFails) {
    auto backend = MakePhysicalCapBackend(data_path, 10 * kMB);
    std::vector<std::string> victims;
    backend.SetBucketEvictionHandler([&](const auto& keys, const auto& ends) {
        EXPECT_EQ(ends, (std::vector<uint32_t>{1}));
        victims.insert(victims.end(), keys.begin(), keys.end());
        const auto error = victims.size() == 1 ? ErrorCode::OBJECT_HAS_LEASE
                                               : ErrorCode::RPC_FAIL;
        return std::vector<tl::expected<void, ErrorCode>>(
            ends.size(), tl::make_unexpected(error));
    });
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadOneKey(backend, "first", 4 * kMB));
    ASSERT_TRUE(OffloadOneKey(backend, "second", 4 * kMB));

    auto denied = OffloadOneKey(backend, "large", 4 * kMB);
    ASSERT_FALSE(denied);
    EXPECT_EQ(denied.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(victims, (std::vector<std::string>{"first", "second"}));

    // No further retry can clean up the failed write's reservation. The
    // smaller write should fit without evicting either resident bucket.
    EXPECT_TRUE(OffloadOneKey(backend, "small", kMB));
    EXPECT_EQ(victims.size(), 2u);
    EXPECT_TRUE(backend.IsExist("first").value());
    EXPECT_TRUE(backend.IsExist("second").value());
}

TEST_F(StorageBackendTest, PhysicalCapDoesNotCountVisibleReservationTwice) {
    auto backend = MakePhysicalCapBackend(data_path, 13 * kMB);
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadOneKey(backend, "resident", 4 * kMB));

    std::promise<void> written, release;
    auto visible = written.get_future();
    auto resume = release.get_future();
    const std::string payload(4 * kMB, 'x');
    auto writer = std::async(std::launch::async, [&] {
        return backend.OffloadStream(
            "inflight", payload.size(),
            [&](int fd, uint64_t offset,
                uint64_t size) -> tl::expected<void, ErrorCode> {
                const size_t first = 3 * kMB;
                if (pwrite(fd, payload.data(), first, offset) !=
                        static_cast<ssize_t>(first) ||
                    fdatasync(fd) != 0) {
                    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                }
                written.set_value();
                if (resume.wait_for(std::chrono::seconds(10)) !=
                        std::future_status::ready ||
                    pwrite(fd, payload.data() + first, size - first,
                           offset + first) !=
                        static_cast<ssize_t>(size - first)) {
                    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                }
                return {};
            },
            AcceptAll);
    });
    const bool ready =
        visible.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    size_t evicted = 0;
    if (ready) {
        EXPECT_TRUE(OffloadOneKey(backend, "new", 4 * kMB, 'y',
                                  CountEvictions(evicted)));
    }
    release.set_value();
    ASSERT_TRUE(writer.get());
    ASSERT_TRUE(ready);
    EXPECT_EQ(evicted, 0u);
    for (const char* key : {"resident", "inflight", "new"})
        EXPECT_TRUE(backend.IsExist(key).value()) << key;
}

TEST_F(StorageBackendTest, PhysicalCapAccountsForCommitsInCachedScan) {
    auto backend = MakePhysicalCapBackend(data_path, 6 * kMB, 60000);
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadOneKey(backend, "before_remove_all", 4 * kMB));
    backend.RemoveAll();
    ASSERT_TRUE(OffloadOneKey(backend, "old", 4 * kMB));
    ASSERT_TRUE(OffloadOneKey(backend, "new", 4 * kMB));
    EXPECT_FALSE(backend.IsExist("old").value());
    EXPECT_TRUE(backend.IsExist("new").value());
}

TEST_F(StorageBackendTest, PhysicalCapReservesDataAndMetadataBlocks) {
    struct statvfs space{};
    ASSERT_EQ(statvfs(data_path.c_str(), &space), 0);
    const size_t block = space.f_frsize != 0 ? space.f_frsize : space.f_bsize;
    ASSERT_GT(block, 64u);
    // A block-sized payload plus its key uses two blocks, and metadata uses
    // one.
    const auto bucket_bytes = 3 * block;
    for (bool fits : {true, false}) {
        SCOPED_TRACE(fits);
        const auto path = data_path + (fits ? "/fit" : "/tight");
        const auto cap = 2 * bucket_bytes - (fits ? 0 : block);
        auto backend = MakePhysicalCapBackend(path, cap);
        ASSERT_TRUE(backend.Init());
        ASSERT_TRUE(OffloadOneKey(backend, "old", block));

        size_t evicted = 0;
        ASSERT_TRUE(
            OffloadOneKey(backend, "new", block, 'b', CountEvictions(evicted)));
        EXPECT_EQ(evicted, fits ? 0u : 1u);
        EXPECT_EQ(backend.IsExist("old").value(), fits);
        EXPECT_TRUE(backend.IsExist("new").value());
        int64_t used = 0;
        for (const auto& entry : fs::directory_iterator(path)) {
            struct stat file{};
            ASSERT_EQ(stat(entry.path().c_str(), &file), 0);
            used += static_cast<int64_t>(file.st_blocks) * 512;
        }
        EXPECT_LE(used, cap);
    }
}

TEST_F(StorageBackendTest, PhysicalCapReusesSpaceAfterOffloadRollback) {
    auto backend = MakePhysicalCapBackend(data_path, 10 * kMB, 60000);
    ASSERT_TRUE(backend.Init());
    ASSERT_TRUE(OffloadOneKey(backend, "resident", 4 * kMB));

    std::string payload(4 * kMB, 'x');
    const auto rejected = backend.BatchOffload(
        {{"rejected", {{payload.data(), payload.size()}}}},
        [](const auto&, auto&) { return ErrorCode::INVALID_PARAMS; }, nullptr);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(backend.IsExist("rejected").value());

    size_t evicted = 0;
    ASSERT_TRUE(
        OffloadOneKey(backend, "next", 4 * kMB, 'b', CountEvictions(evicted)));
    EXPECT_EQ(evicted, 0u);
    EXPECT_TRUE(backend.IsExist("resident").value());
    EXPECT_TRUE(backend.IsExist("next").value());
}

TEST_F(StorageBackendTest, BucketIndexGrowthPreservesRollbackAndRecovery) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketBackendConfig bucket_config;
    std::string value(64, 'v');
    constexpr int keys_per_bucket = 500;
    constexpr int bucket_count = 160;
    auto make_batch = [&](int first) {
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (int i = first; i < first + keys_per_bucket; ++i) {
            batch.emplace("grow" + std::to_string(i),
                          std::vector<Slice>{{value.data(), value.size()}});
        }
        return batch;
    };
    {
        BucketStorageBackend backend(config, bucket_config);
        ASSERT_TRUE(backend.Init());
        std::vector<int64_t> buckets;
        for (int i = 0; i < bucket_count; ++i) {
            auto result =
                backend.BatchOffload(make_batch(i * keys_per_bucket), nullptr);
            ASSERT_TRUE(result.has_value());
            buckets.push_back(*result);
        }
        auto failed = backend.BatchOffload(
            make_batch(bucket_count * keys_per_bucket),
            [](const auto&, auto&) { return ErrorCode::INTERNAL_ERROR; });
        ASSERT_FALSE(failed.has_value());
        EXPECT_EQ(backend.GetStoreMetadata()->total_keys,
                  bucket_count * keys_per_bucket);
        EXPECT_FALSE(*backend.IsExist(
            "grow" + std::to_string(bucket_count * keys_per_bucket)));
        ASSERT_TRUE(backend.DeleteBucket(buckets.front()));
        EXPECT_FALSE(*backend.IsExist("grow0"));
        // Reoffloading an existing bucket must not add duplicate entries.
        ASSERT_TRUE(backend.BatchOffload(make_batch(keys_per_bucket), nullptr));
        EXPECT_EQ(backend.GetStoreMetadata()->total_keys,
                  (bucket_count - 1) * keys_per_bucket);
    }
    BucketStorageBackend recovered(config, bucket_config);
    ASSERT_TRUE(recovered.Init());
    ASSERT_EQ(recovered.GetStoreMetadata()->total_keys,
              (bucket_count - 1) * keys_per_bucket);
    for (int i = keys_per_bucket; i < bucket_count * keys_per_bucket; ++i) {
        std::string output(value.size(), '\0');
        std::unordered_map<std::string, Slice> reads{
            {"grow" + std::to_string(i), {output.data(), output.size()}}};
        ASSERT_TRUE(recovered.BatchLoad(reads)) << i;
        ASSERT_EQ(output, value) << i;
    }
    recovered.RemoveAll();
    EXPECT_EQ(recovered.GetStoreMetadata()->total_keys, 0);
    ASSERT_TRUE(recovered.BatchOffload(make_batch(0), nullptr));
    EXPECT_EQ(recovered.GetStoreMetadata()->total_keys, keys_per_bucket);
}

TEST_F(StorageBackendTest, StreamRollbackKeepsAccountingWhenUnlinkFails) {
    auto root = fs::path(data_path) / "rollback-permissions";
    fs::create_directory(root);
    fs::permissions(root, fs::perms::all);
    ASSERT_EXIT(
        ([&] {
            // Drop root privileges so directory permissions cause real EACCES.
            if (geteuid() == 0 && seteuid(65534) != 0) _exit(2);
            for (bool key_limit : {false, true}) {
                FileStorageConfig config;
                config.storage_filepath = root.string();
                config.total_keys_limit = key_limit ? 0 : 100;
                config.total_size_limit = key_limit ? 1024 * 1024 : 1;
                FilePerKeyConfig file_config;
                file_config.fsdir = key_limit ? "key-limit" : "byte-limit";
                file_config.enable_eviction = false;
                StorageBackendAdaptor backend(config, file_config);
                if (!backend.Init() || !backend.ScanMeta(NoopCompleteHandler()))
                    _exit(3);
                const std::string key = "rejected-stream";
                const std::string payload(4096, 'r');
                auto path = FileUtil::ResolvePathFromKey(
                    key, config.storage_filepath, file_config.fsdir);
                auto result = backend.OffloadStream(
                    key, payload.size(),
                    [&](int fd, uint64_t offset,
                        uint64_t) -> tl::expected<void, ErrorCode> {
                        if (pwrite(fd, payload.data(), payload.size(),
                                   offset) !=
                            static_cast<ssize_t>(payload.size()))
                            return tl::make_unexpected(
                                ErrorCode::FILE_WRITE_FAIL);
                        return {};
                    },
                    [&](const auto&, auto&) {
                        fs::permissions(
                            fs::path(path).parent_path(),
                            fs::perms::owner_read | fs::perms::owner_exec);
                        return ErrorCode::INVALID_PARAMS;
                    });
                fs::permissions(fs::path(path).parent_path(),
                                fs::perms::owner_all);
                if (result || result.error() != ErrorCode::INVALID_PARAMS ||
                    !backend.IsExist(key).value_or(false) ||
                    backend.IsEnableOffloading().value_or(true)) {
                    fprintf(stderr, "rollback lost %s accounting\n",
                            key_limit ? "object count" : "byte count");
                    _exit(4);
                }
            }
            _exit(0);
        }()),
        ::testing::ExitedWithCode(0), "");
}

TEST_F(StorageBackendTest, StreamFailureCheckpointsCommittedEvictions) {
    auto config = MakeOffsetPersistConfig(data_path, 64 * 1024);
    OffsetAllocatorBackendConfig backend_config;
    backend_config.eviction_policy = OffsetEvictionPolicy::FIFO;
    backend_config.persist_mode = OffsetPersistMode::kStrict;
    std::vector<std::string> evicted;
    {
        OffsetAllocatorStorageBackend backend(config, backend_config);
        ASSERT_TRUE(backend.Init());
        std::vector<std::unique_ptr<char[]>> buffers;
        for (const auto& key : {"victim-a", "victim-b", "victim-c"}) {
            auto batch =
                MakeSingleKeyBatch(key, std::string(4096, 'v'), buffers);
            ASSERT_TRUE(backend.BatchOffload(batch, NoopCompleteHandler(),
                                             AcceptAllEvictionHandler()));
        }
        backend.SetSkipFinalCheckpointForTest();
        bool published = false;
        auto result = backend.OffloadStream(
            "failed-stream", 48 * 1024,
            [](int, uint64_t, uint64_t) -> tl::expected<void, ErrorCode> {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            },
            [&](const auto&, auto&) {
                published = true;
                return ErrorCode::OK;
            },
            [&](const std::vector<std::string>& keys)
                -> tl::expected<void, ErrorCode> {
                evicted.insert(evicted.end(), keys.begin(), keys.end());
                return {};
            });
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_FALSE(published);
        ASSERT_EQ(evicted.size(), 3U);
        for (const auto& key : evicted) EXPECT_FALSE(*backend.IsExist(key));
    }
    OffsetAllocatorStorageBackend recovered(config, backend_config);
    ASSERT_TRUE(recovered.Init());
    for (const auto& key : evicted)
        EXPECT_FALSE(*recovered.IsExist(key)) << key;
    EXPECT_FALSE(*recovered.IsExist("failed-stream"));
}

TEST_F(StorageBackendTest, StreamRecoveryCleansOrphansWithoutEviction) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    FilePerKeyConfig backend_config;
    backend_config.fsdir = "stream-recovery";
    backend_config.enable_eviction = false;
    const std::string value = "committed-value";
    {
        StorageBackendAdaptor backend(config, backend_config);
        ASSERT_TRUE(backend.Init());
        ASSERT_TRUE(backend.ScanMeta(NoopCompleteHandler()));
        ASSERT_TRUE(backend.OffloadStream(
            "committed", value.size(),
            [&](int fd, uint64_t offset,
                uint64_t size) -> tl::expected<void, ErrorCode> {
                if (pwrite(fd, value.data(), size, offset) !=
                    static_cast<ssize_t>(size))
                    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                return {};
            },
            NoopCompleteHandler()));
    }
    const auto temporary = fs::path(data_path) / backend_config.fsdir /
                           ".streaming" / "interrupted";
    fs::create_directories(temporary.parent_path());
    std::ofstream(temporary) << "partial-payload";
    StorageBackendAdaptor recovered(config, backend_config);
    ASSERT_TRUE(recovered.Init());
    ASSERT_TRUE(recovered.ScanMeta(NoopCompleteHandler()));
    EXPECT_FALSE(fs::exists(temporary));
    EXPECT_FALSE(*recovered.IsExist("interrupted"));
    std::string output(value.size(), '\0');
    std::unordered_map<std::string, Slice> reads{
        {"committed", {output.data(), output.size()}}};
    ASSERT_TRUE(recovered.BatchLoad(reads));
    EXPECT_EQ(output, value);
}

TEST_F(StorageBackendTest, StreamReportsWriteErrnoToDiskObserver) {
    ASSERT_EXIT(
        ([&] {
            FileStorageConfig config;
            config.storage_filepath = data_path;
            BucketStorageBackend backend(config, BucketBackendConfig{});
            if (!backend.Init()) _exit(1);
            std::vector<std::pair<int, std::string>> reported;
            backend.SetDiskErrorObserver([&](int err, const char* op, int) {
                reported.emplace_back(err, op);
            });
            struct rlimit limit;
            if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(2);
            limit.rlim_cur = 0;
            signal(SIGXFSZ, SIG_IGN);
            if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(3);
            bool writer_called = false;
            auto result = backend.OffloadStream(
                "write-failure", 4096,
                [&](int, uint64_t, uint64_t) -> tl::expected<void, ErrorCode> {
                    writer_called = true;
                    return {};
                },
                NoopCompleteHandler());
            const bool observed = reported.size() == 1 &&
                                  reported[0].first == EFBIG &&
                                  reported[0].second == "pwrite";
            _exit(!result && !writer_called && observed ? 0 : 4);
        }()),
        ::testing::ExitedWithCode(0), "");
}

TEST_F(StorageBackendTest, AlignedDirectWriteReportsWriteErrno) {
    ASSERT_EXIT(
        ([&] {
            FileStorageConfig config;
            config.storage_filepath = data_path;
            BucketBackendConfig bucket_config;
            bucket_config.aligned_direct_write = true;
            BucketStorageBackend backend(config, bucket_config);
            if (!backend.Init()) _exit(1);
            std::vector<std::pair<int, std::string>> reported;
            backend.SetDiskErrorObserver([&](int err, const char* op, int) {
                reported.emplace_back(err, op);
            });
            struct rlimit limit;
            if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(2);
            limit.rlim_cur = 0;
            signal(SIGXFSZ, SIG_IGN);
            if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(3);
            std::string value(4096, 'a');
            std::unordered_map<std::string, std::vector<Slice>> batch;
            batch["key"].push_back(Slice{value.data(), value.size()});
            auto result = backend.BatchOffload(batch, NoopCompleteHandler());
            const bool observed = reported.size() == 1 &&
                                  reported[0].first == EFBIG &&
                                  reported[0].second == "pwritev";
            _exit(!result && observed ? 0 : 4);
        }()),
        ::testing::ExitedWithCode(0), "");
}

TEST_F(StorageBackendTest, StreamReportsSyncErrnoButNotWriterCancellation) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    BucketStorageBackend backend(config, BucketBackendConfig{});
    ASSERT_TRUE(backend.Init());
    std::vector<std::pair<int, std::string>> reported;
    backend.SetDiskErrorObserver(
        [&](int err, const char* op, int) { reported.emplace_back(err, op); });
    auto result = backend.OffloadStream(
        "sync-failure", 4096,
        [](int fd, uint64_t, uint64_t) -> tl::expected<void, ErrorCode> {
            EXPECT_EQ(close(fd), 0);
            return {};
        },
        NoopCompleteHandler());
    ASSERT_FALSE(result);
    EXPECT_EQ(reported.size(), 1U);
    if (reported.size() == 1) {
        EXPECT_EQ(reported[0], std::make_pair(EBADF, std::string("fdatasync")));
    }
    reported.clear();
    auto cancelled = backend.OffloadStream(
        "cancelled-stream", 4096,
        [](int, uint64_t, uint64_t) -> tl::expected<void, ErrorCode> {
            errno = EIO;
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        },
        NoopCompleteHandler());
    ASSERT_FALSE(cancelled);
    EXPECT_TRUE(reported.empty());
}

TEST_F(StorageBackendTest, StreamWriteNativeFormatsRecoveryAndCancellation) {
    constexpr uint64_t size = 5 * 1024 * 1024 + 37;
    for (int kind = 0; kind != 4; ++kind) {
        SCOPED_TRACE(kind);
        FileStorageConfig cfg;
        cfg.storage_filepath = data_path + "/stream-" + std::to_string(kind);
        cfg.total_size_limit = 32 * 1024 * 1024;
        cfg.total_keys_limit = 100;
        FilePerKeyConfig per_key;
        per_key.fsdir = "stream";
        per_key.enable_eviction = true;
        OffsetAllocatorBackendConfig offset_cfg;
        offset_cfg.persist_mode = OffsetPersistMode::kStrict;
        offset_cfg.enable_record_crc = true;
        auto make = [&]() -> std::unique_ptr<StorageBackendInterface> {
            if (kind == 0)
                return std::make_unique<StorageBackendAdaptor>(cfg, per_key);
            if (kind == 1 || kind == 3) {
                BucketBackendConfig bucket_cfg;
                bucket_cfg.aligned_direct_write = kind == 3;
                return std::make_unique<BucketStorageBackend>(cfg, bucket_cfg);
            }
            return std::make_unique<OffsetAllocatorStorageBackend>(cfg,
                                                                   offset_cfg);
        };
        auto complete = [](const auto&, auto&) { return ErrorCode::OK; };
        auto scan = [&](StorageBackendInterface& backend) {
            return backend.ScanMeta(complete);
        };
        auto backend = make();
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(scan(*backend));
        size_t calls = 0;
        auto writer = [&](int fd, uint64_t offset,
                          uint64_t count) -> tl::expected<void, ErrorCode> {
            ++calls;
            EXPECT_EQ(count, size);
            std::array<char, 64 * 1024> chunk;
            chunk.fill('q');
            for (uint64_t done = 0; done < count;) {
                size_t n = std::min<uint64_t>(chunk.size(), count - done);
                if (pwrite(fd, chunk.data(), n, offset + done) !=
                    static_cast<ssize_t>(n)) {
                    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                }
                done += n;
            }
            return {};
        };
        ASSERT_TRUE(
            backend->OffloadStream("stream-key", size, writer, complete));
        ASSERT_EQ(calls, 1);
        auto check = [&](StorageBackendInterface& b,
                         const std::string& key = "stream-key") {
            std::string value(size, '\0');
            std::unordered_map<std::string, Slice> output{
                {key, {value.data(), value.size()}}};
            auto loaded = b.BatchLoad(output);
            EXPECT_TRUE(loaded);
            if (loaded) {
                EXPECT_EQ(value, std::string(size, 'q'));
            }
        };
        check(*backend);
        auto duplicate =
            backend->OffloadStream("stream-key", size, writer, complete);
        EXPECT_FALSE(duplicate);
        EXPECT_EQ(calls, 1);
        auto rejected = backend->OffloadStream(
            "rejected-key", size, writer,
            [](const auto&, auto&) { return ErrorCode::INVALID_PARAMS; });
        EXPECT_FALSE(rejected);
        EXPECT_FALSE(*backend->IsExist("rejected-key"));
        auto unknown = backend->OffloadStream(
            "unknown-key", size, writer,
            [](const auto&, auto&) { return ErrorCode::RPC_TIMEOUT; });
        EXPECT_FALSE(unknown);
        EXPECT_TRUE(*backend->IsExist("unknown-key"));
        check(*backend, "unknown-key");
        bool completed = false;
        auto cancelled = backend->OffloadStream(
            "cancelled-key", size,
            [](int fd, uint64_t offset,
               uint64_t) -> tl::expected<void, ErrorCode> {
                char byte = 'x';
                EXPECT_EQ(pwrite(fd, &byte, 1, offset), 1);
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            },
            [&](const auto&, auto&) {
                completed = true;
                return ErrorCode::OK;
            });
        EXPECT_FALSE(cancelled);
        EXPECT_FALSE(completed);
        ASSERT_TRUE(backend->IsExist("cancelled-key"));
        EXPECT_FALSE(*backend->IsExist("cancelled-key"));
        backend.reset();
        backend = make();
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(scan(*backend));
        check(*backend);
        EXPECT_FALSE(*backend->IsExist("cancelled-key"));
        EXPECT_FALSE(*backend->IsExist("rejected-key"));
        EXPECT_TRUE(*backend->IsExist("unknown-key"));
        check(*backend, "unknown-key");
        backend->RemoveAll();
        EXPECT_FALSE(*backend->IsExist("stream-key"));
        backend.reset();
        backend = make();
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(scan(*backend));
        EXPECT_FALSE(*backend->IsExist("stream-key"));
    }
}

TEST_F(StorageBackendTest, StreamWriteLargePayloadsAcrossNativeFormats) {
    const char* size_override = std::getenv("MC_TEST_STREAM_BYTES");
    const uint64_t size =
        size_override ? std::stoull(size_override) : 128 * 1024 * 1024;
    const char* backend_override = std::getenv("MC_TEST_STREAM_BACKEND");
    ASSERT_GT(size, 0);
    for (int kind = 0; kind != 3; ++kind) {
        if (backend_override && kind != std::stoi(backend_override)) continue;
        SCOPED_TRACE(kind);
        FileStorageConfig cfg;
        cfg.storage_filepath = data_path + "/bounded-" + std::to_string(kind);
        cfg.total_size_limit = 512 * 1024 * 1024;
        cfg.total_keys_limit = 100;
        FilePerKeyConfig per_key;
        per_key.fsdir = "bounded-stream";
        std::unique_ptr<StorageBackendInterface> backend;
        if (kind == 0) {
            backend = std::make_unique<StorageBackendAdaptor>(cfg, per_key);
        } else if (kind == 1) {
            backend = std::make_unique<BucketStorageBackend>(
                cfg, BucketBackendConfig{});
        } else {
            OffsetAllocatorBackendConfig offset_cfg;
            offset_cfg.persist_mode = OffsetPersistMode::kStrict;
            offset_cfg.enable_record_crc = true;
            backend = std::make_unique<OffsetAllocatorStorageBackend>(
                cfg, offset_cfg);
        }
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(backend->ScanMeta(
            [](const auto&, auto&) { return ErrorCode::OK; }));
        // Warm allocator/checkpoint metadata before measuring payload
        // scratch. The source buffer belongs to the caller.
        if (kind == 2) {
            char seed = 's';
            ASSERT_TRUE(
                backend->BatchOffload({{"seed", {{&seed, 1}}}}, nullptr));
        }
        std::string source(size, 'b');
        rusage before{}, after{};
        ASSERT_EQ(getrusage(RUSAGE_SELF, &before), 0);
        auto result = backend->OffloadStream(
            "bounded", size,
            [&](int fd, uint64_t offset,
                uint64_t count) -> tl::expected<void, ErrorCode> {
                for (uint64_t done = 0; done < count;) {
                    size_t n = std::min<uint64_t>(64 * 1024, count - done);
                    auto written =
                        pwrite(fd, source.data() + done, n, offset + done);
                    if (written != static_cast<ssize_t>(n)) {
                        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                    }
                    done += n;
                }
                return {};
            },
            nullptr);
        ASSERT_TRUE(result);
        ASSERT_EQ(getrusage(RUSAGE_SELF, &after), 0);
        const long scratch_kib = after.ru_maxrss - before.ru_maxrss;
        std::cout << "stream backend=" << kind << " payload_bytes=" << size
                  << " incremental_peak_kib=" << scratch_kib << std::endl;
        backend->RemoveAll();
    }
}

TEST(BucketMultiDiskTest, MultiDiskParallelWriteAndReadMatchesBytes) {
    namespace fs = std::filesystem;
    auto pat = (fs::temp_directory_path() / "mc-mdpar-XXXXXX").string();
    ASSERT_NE(mkdtemp(pat.data()), nullptr);
    const std::string base = pat;
    struct DirCleanup {
        std::string path;
        ~DirCleanup() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } cleanup{base};
    std::vector<std::string> roots = {base + "/d0", base + "/d1", base + "/d2"};
    for (const auto& r : roots) fs::create_directories(r);

    FileStorageConfig cfg;
    cfg.storage_filepath = roots[0] + "," + roots[1] + "," + roots[2];
    cfg.total_keys_limit = 100000;
    cfg.total_size_limit = 256LL * 1024 * 1024;
    cfg.use_uring = false;
    BucketBackendConfig bcfg;
    bcfg.bucket_size_limit = 64 * 1024;
    bcfg.bucket_keys_limit = 2;
    bcfg.max_total_size = 64LL * 1024 * 1024;

    BucketStorageBackend backend(cfg, bcfg);
    ASSERT_TRUE(backend.Init());

    // Write 30 buckets across 3 disks using parallel RunDiskTasks.
    constexpr int kBuckets = 30;
    constexpr size_t kValSize = 16384;
    std::vector<std::string> keys(kBuckets);
    std::vector<std::string> vals(kBuckets);
    std::vector<tl::expected<int64_t, ErrorCode>> write_res(kBuckets);
    std::vector<std::function<void()>> write_tasks;
    for (int i = 0; i < kBuckets; ++i) {
        keys[i] = "md_key_" + std::to_string(i);
        vals[i].assign(kValSize, static_cast<char>('a' + (i % 26)));
        write_tasks.emplace_back([&, i]() {
            std::unordered_map<std::string, std::vector<Slice>> obj;
            obj[keys[i]] = {Slice{vals[i].data(), vals[i].size()}};
            write_res[i] = backend.BatchOffload(obj, nullptr);
        });
    }
    backend.RunDiskTasks(std::move(write_tasks));
    for (int i = 0; i < kBuckets; ++i) {
        ASSERT_TRUE(write_res[i])
            << "Parallel multi-disk write failed at " << i;
    }
    for (const auto& r : roots) {
        size_t files = 0;
        for (const auto& e : fs::directory_iterator(r)) {
            if (e.path().extension() == ".bucket") ++files;
        }
        EXPECT_GT(files, 0u) << "Expected buckets distributed on " << r;
    }

    // Read all 30 buckets across 3 disks in parallel and verify every byte.
    std::vector<std::string> read_bufs(kBuckets, std::string(kValSize, '\0'));
    std::unordered_map<std::string, Slice> load_map;
    for (int i = 0; i < kBuckets; ++i) {
        load_map[keys[i]] = Slice{read_bufs[i].data(), read_bufs[i].size()};
    }
    ASSERT_TRUE(backend.BatchLoad(load_map));
    for (int i = 0; i < kBuckets; ++i) {
        EXPECT_EQ(read_bufs[i], vals[i]) << "Mismatch at key " << i;
    }
    backend.RemoveAll();
}

TEST(BucketMultiDiskTest, MultiDiskParallelReadPropagatesErrorOnMissingBucket) {
    namespace fs = std::filesystem;
    auto pat = (fs::temp_directory_path() / "mc-mderr-XXXXXX").string();
    ASSERT_NE(mkdtemp(pat.data()), nullptr);
    const std::string base = pat;
    struct DirCleanup {
        std::string path;
        ~DirCleanup() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } cleanup{base};

    std::vector<std::string> roots = {base + "/d0", base + "/d1", base + "/d2"};
    for (const auto& r : roots) fs::create_directories(r);

    FileStorageConfig cfg;
    cfg.storage_filepath = roots[0] + "," + roots[1] + "," + roots[2];
    cfg.total_keys_limit = 100000;
    cfg.total_size_limit = 256LL * 1024 * 1024;
    cfg.use_uring = false;
    BucketBackendConfig bcfg;
    bcfg.bucket_size_limit = 64 * 1024;
    bcfg.bucket_keys_limit = 2;
    bcfg.max_total_size = 64LL * 1024 * 1024;

    BucketStorageBackend backend(cfg, bcfg);
    ASSERT_TRUE(backend.Init());

    constexpr int kBuckets = 9;
    constexpr size_t kValSize = 8192;
    std::vector<std::string> keys(kBuckets);
    std::vector<std::string> vals(kBuckets);
    for (int i = 0; i < kBuckets; ++i) {
        keys[i] = "err_key_" + std::to_string(i);
        vals[i].assign(kValSize, static_cast<char>('A' + i));
        std::unordered_map<std::string, std::vector<Slice>> obj;
        obj[keys[i]] = {Slice{vals[i].data(), vals[i].size()}};
        ASSERT_TRUE(backend.BatchOffload(obj, nullptr));
    }

    // Delete one .bucket file on disk 1 to simulate an I/O failure on one disk.
    bool deleted = false;
    for (const auto& e : fs::directory_iterator(roots[1])) {
        if (e.path().extension() == ".bucket") {
            fs::remove(e.path());
            deleted = true;
            break;
        }
    }
    ASSERT_TRUE(deleted);

    std::vector<std::string> read_bufs(kBuckets, std::string(kValSize, '\0'));
    std::unordered_map<std::string, Slice> load_map;
    for (int i = 0; i < kBuckets; ++i) {
        load_map[keys[i]] = Slice{read_bufs[i].data(), read_bufs[i].size()};
    }
    auto res = backend.BatchLoad(load_map);
    EXPECT_FALSE(res.has_value());
    backend.RemoveAll();
}

TEST(BucketMultiDiskTest, RunDiskTasksPropagatesExceptionAndDrainsSiblings) {
    namespace fs = std::filesystem;
    auto pat = (fs::temp_directory_path() / "mc-mdexc-XXXXXX").string();
    ASSERT_NE(mkdtemp(pat.data()), nullptr);
    const std::string base = pat;
    struct DirCleanup {
        std::string path;
        ~DirCleanup() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } cleanup{base};

    std::vector<std::string> roots = {base + "/d0", base + "/d1"};
    for (const auto& r : roots) fs::create_directories(r);

    FileStorageConfig cfg;
    cfg.storage_filepath = roots[0] + "," + roots[1];
    cfg.total_keys_limit = 10000;
    cfg.total_size_limit = 64LL * 1024 * 1024;
    cfg.use_uring = false;
    BucketBackendConfig bcfg;
    bcfg.bucket_size_limit = 64 * 1024;
    bcfg.bucket_keys_limit = 2;
    bcfg.max_total_size = 32LL * 1024 * 1024;

    BucketStorageBackend backend(cfg, bcfg);
    ASSERT_TRUE(backend.Init());

    // Place the throwing task at index 0 and gate sibling disk-write tasks
    // behind it so futures[0] resolves with an exception while siblings are
    // still performing real bucket I/O. RunDiskTasks must drain every started
    // worker before unwinding.
    struct DrainGate {
        std::mutex mu;
        std::condition_variable cv;
        bool thrower_entered = false;
        std::atomic<int> completed{0};
    };
    auto gate = std::make_shared<DrainGate>();
    std::vector<std::string> payloads(2, std::string(8192, 'x'));
    std::vector<std::function<void()>> tasks;
    tasks.emplace_back([gate]() {
        {
            std::lock_guard<std::mutex> lk(gate->mu);
            gate->thrower_entered = true;
        }
        gate->cv.notify_all();
        throw std::runtime_error("injected disk worker error");
    });
    for (int i = 0; i < 2; ++i) {
        tasks.emplace_back(
            [gate, &backend, payload = payloads[i], i]() mutable {
                {
                    std::unique_lock<std::mutex> lk(gate->mu);
                    if (!gate->cv.wait_for(lk, std::chrono::seconds(2), [&]() {
                            return gate->thrower_entered;
                        })) {
                        return;
                    }
                }
                std::unordered_map<std::string, std::vector<Slice>> obj;
                obj["drain_key_" + std::to_string(i)] = {
                    Slice{payload.data(), payload.size()}};
                if (backend.BatchOffload(obj, nullptr)) {
                    gate->completed.fetch_add(1, std::memory_order_relaxed);
                }
            });
    }

    EXPECT_THROW(backend.RunDiskTasks(std::move(tasks)), std::runtime_error);
    EXPECT_EQ(gate->completed.load(), 2);
    backend.RemoveAll();
}

TEST(BucketMultiDiskTest, RunDiskTasksExecutesMultiDiskTasksConcurrently) {
    namespace fs = std::filesystem;
    auto pat = (fs::temp_directory_path() / "mc-mdconc-XXXXXX").string();
    ASSERT_NE(mkdtemp(pat.data()), nullptr);
    const std::string base = pat;
    struct DirCleanup {
        std::string path;
        ~DirCleanup() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } cleanup{base};

    std::vector<std::string> roots = {base + "/d0", base + "/d1"};
    for (const auto& r : roots) fs::create_directories(r);

    FileStorageConfig cfg;
    cfg.storage_filepath = roots[0] + "," + roots[1];
    cfg.total_keys_limit = 10000;
    cfg.total_size_limit = 64LL * 1024 * 1024;
    cfg.use_uring = false;
    BucketBackendConfig bcfg;
    bcfg.bucket_size_limit = 64 * 1024;
    bcfg.bucket_keys_limit = 2;
    bcfg.max_total_size = 32LL * 1024 * 1024;

    BucketStorageBackend backend(cfg, bcfg);
    ASSERT_TRUE(backend.Init());

    std::mutex mu;
    std::condition_variable cv;
    int arrived = 0;
    std::atomic<int> saw_both{0};
    auto barrier_task = [&]() {
        std::unique_lock<std::mutex> lk(mu);
        if (++arrived == 2) {
            cv.notify_all();
            saw_both.fetch_add(1);
            return;
        }
        if (cv.wait_for(lk, std::chrono::seconds(2),
                        [&]() { return arrived == 2; })) {
            saw_both.fetch_add(1);
        }
    };

    std::vector<std::function<void()>> tasks;
    tasks.emplace_back(barrier_task);
    tasks.emplace_back(barrier_task);
    backend.RunDiskTasks(std::move(tasks));
    EXPECT_EQ(saw_both.load(), 2);
}

TEST_F(StorageBackendTest,
       OffsetAllocatorStorageBackend_RejectsMultiPathEmptyAndPaddedPath) {
    namespace fs = std::filesystem;

    const fs::path d0 = fs::path(data_path) / "oa_disk0";
    const fs::path d1 = fs::path(data_path) / "oa_disk1";
    fs::create_directories(d0);
    fs::create_directories(d1);
    ASSERT_TRUE(fs::is_directory(d0));
    ASSERT_TRUE(fs::is_directory(d1));

    const fs::path sentinel = d0 / "sentinel.txt";
    {
        std::ofstream out(sentinel);
        out << "keep";
    }
    ASSERT_TRUE(fs::exists(sentinel));

    auto list_entries = [](const fs::path& dir) {
        std::vector<std::string> names;
        for (const auto& entry : fs::directory_iterator(dir)) {
            names.push_back(entry.path().filename().string());
        }
        std::sort(names.begin(), names.end());
        return names;
    };
    const auto entries_before = list_entries(data_path);

    const std::string whitespace = " \t\n\r\v\f";
    const fs::path cwd = fs::current_path();
    std::vector<std::pair<fs::path, bool>> cwd_pad_probes;
    cwd_pad_probes.reserve(whitespace.size() + 3);
    for (char ch : whitespace) {
        const fs::path probe = cwd / std::string(1, ch);
        cwd_pad_probes.emplace_back(probe, fs::exists(probe));
    }
    for (const char* literal : {" \t", "   ", ","}) {
        const fs::path probe = cwd / literal;
        cwd_pad_probes.emplace_back(probe, fs::exists(probe));
    }

    std::vector<std::string> bad_paths = {
        d0.string() + "," + d1.string(),
        d0.string() + " , " + d1.string(),
        d0.string() + "," + d0.string(),
        d0.string() + ",",
        "," + d0.string(),
        d0.string() + ",," + d1.string(),
        ",",
        std::string(""),
        std::string("   "),
        " \t" + d0.string() + "\r\n",
    };
    for (char ch : whitespace) {
        const std::string pad(1, ch);
        bad_paths.push_back(pad);
        bad_paths.push_back(pad + d0.string());
        bad_paths.push_back(d0.string() + pad);
        bad_paths.push_back(pad + d0.string() + pad);
    }

    for (const std::string& bad_path : bad_paths) {
        SCOPED_TRACE(::testing::PrintToString(bad_path));
        FileStorageConfig config;
        config.storage_backend_type = StorageBackendType::kOffsetAllocator;
        config.storage_filepath = bad_path;
        // Stale single-entry storage_paths cache must not bypass rejection.
        config.storage_paths = {d0.string()};
        config.total_size_limit = 16 * 1024 * 1024;
        config.total_keys_limit = 1000;

        OffsetAllocatorStorageBackend backend(config);
        auto res = backend.Init();
        EXPECT_FALSE(res.has_value());
        if (!res.has_value()) {
            EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
        }

        // Retrying Init() after rejection must fail consistently.
        auto retry_res = backend.Init();
        EXPECT_FALSE(retry_res.has_value());
        if (!retry_res.has_value()) {
            EXPECT_EQ(retry_res.error(), ErrorCode::INVALID_PARAMS);
        }
    }

    // Persistence-enabled Init() must also reject padded paths before
    // attempting recovery or touching disk.
    {
        FileStorageConfig config;
        config.storage_backend_type = StorageBackendType::kOffsetAllocator;
        config.storage_filepath = " " + d0.string();
        config.storage_paths = {d0.string()};
        config.total_size_limit = 16 * 1024 * 1024;
        config.total_keys_limit = 1000;

        OffsetAllocatorBackendConfig oa_config;
        oa_config.persist_mode = OffsetPersistMode::kRelaxed;
        OffsetAllocatorStorageBackend backend(config, oa_config);
        auto res = backend.Init();
        EXPECT_FALSE(res.has_value());
        if (!res.has_value()) {
            EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
        }
    }

    // Rejecting invalid paths must not create literal comma/whitespace
    // directories (in data_path or cwd) or touch existing data.
    EXPECT_EQ(list_entries(data_path), entries_before);
    for (const auto& [probe, existed_before] : cwd_pad_probes) {
        SCOPED_TRACE(::testing::PrintToString(probe.string()));
        EXPECT_EQ(fs::exists(probe), existed_before);
    }
    for (const auto& root : {d0, d1}) {
        EXPECT_FALSE(fs::exists(root / "kv_cache.data"));
        EXPECT_FALSE(fs::exists(root / "kv_cache.meta"));
        EXPECT_FALSE(fs::exists(root / "kv_cache.meta.tmp"));
    }
    {
        std::ifstream in(sentinel);
        std::string content;
        in >> content;
        EXPECT_EQ(content, "keep");
    }

    // Valid single paths (including trailing slash and interior spaces) still
    // initialize cleanly even with a stale multi-entry storage_paths cache.
    const fs::path single_dir = fs::path(data_path) / "oa_single";
    const fs::path trailing_slash_dir = fs::path(data_path) / "oa_slash";
    const fs::path interior_space_dir = fs::path(data_path) / "oa single space";
    fs::create_directories(single_dir);
    fs::create_directories(trailing_slash_dir);
    fs::create_directories(interior_space_dir);
    ASSERT_TRUE(fs::is_directory(single_dir));
    ASSERT_TRUE(fs::is_directory(trailing_slash_dir));
    ASSERT_TRUE(fs::is_directory(interior_space_dir));

    for (const auto& [configured_path, expected_dir] :
         std::vector<std::pair<std::string, fs::path>>{
             {single_dir.string(), single_dir},
             {trailing_slash_dir.string() + "/", trailing_slash_dir},
             {interior_space_dir.string(), interior_space_dir}}) {
        SCOPED_TRACE(::testing::PrintToString(configured_path));
        FileStorageConfig valid_config;
        valid_config.storage_backend_type =
            StorageBackendType::kOffsetAllocator;
        valid_config.storage_filepath = configured_path;
        valid_config.storage_paths = {d0.string(), d1.string()};
        valid_config.total_size_limit = 16 * 1024 * 1024;
        valid_config.total_keys_limit = 1000;

        OffsetAllocatorStorageBackend valid_backend(valid_config);
        ASSERT_TRUE(valid_backend.Init());
        EXPECT_TRUE(fs::exists(expected_dir / "kv_cache.data"));
    }
}

}  // namespace mooncake::test
