#include "storage_backend.h"

#include <gtest/gtest.h>
#include <ylt/struct_pb.hpp>

#include <algorithm>
#include <barrier>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>
#include <unistd.h>

namespace mooncake::test {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* original = std::getenv(name)) original_ = original;
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }
    ~ScopedEnvVar() {
        if (original_) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }
    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

   private:
    std::string name_;
    std::optional<std::string> original_;
};

struct WriteMode {
    const char* direct;
    const char* threads;
    bool use_uring;
};

std::vector<WriteMode> WriteModes() {
    const char* direct_settings[] = {nullptr,  "0",    "false",
                                     "packed", "true", "1"};
    std::vector<WriteMode> modes;
    for (const char* direct : direct_settings) {
        modes.push_back({direct, "8", false});
    }
#ifdef USE_URING
    for (const char* threads : {"1", "4", "8"}) {
        for (const char* direct : direct_settings) {
            modes.push_back({direct, threads, true});
        }
    }
    // Out-of-range counts clamp; invalid counts use the serial default.
    for (const char* threads : {"0", "-2", "9", "invalid"}) {
        modes.push_back({"true", threads, true});
    }
    modes.push_back({"true", nullptr, true});
#endif
    return modes;
}

class BucketDirectWriteTest : public ::testing::TestWithParam<WriteMode> {
   protected:
    using Values = std::unordered_map<std::string, std::string>;
    std::filesystem::path path_;
    FileStorageConfig file_config_;
    BucketBackendConfig bucket_config_;
    std::unique_ptr<ScopedEnvVar> direct_env_;
    std::unique_ptr<ScopedEnvVar> threads_env_;

    void SetUp() override {
        direct_env_ = std::make_unique<ScopedEnvVar>(
            "MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", GetParam().direct);
        threads_env_ = std::make_unique<ScopedEnvVar>(
            "MOONCAKE_OFFLOAD_BUCKET_COPY_THREADS", GetParam().threads);
        char directory[] = "/tmp/mooncake-bucket-direct-XXXXXX";
        ASSERT_NE(mkdtemp(directory), nullptr);
        path_ = directory;
        file_config_.storage_filepath = path_.string();
        file_config_.use_uring = GetParam().use_uring;
        bucket_config_.max_total_size = 128 * 1024 * 1024;
        bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    }

    void TearDown() override {
        std::error_code ec;
        if (!path_.empty()) std::filesystem::remove_all(path_, ec);
    }

    bool DirectEnabled() const {
        const auto mode = GetParam();
        return mode.use_uring && mode.direct &&
               (std::string(mode.direct) == "true" ||
                std::string(mode.direct) == "packed" ||
                std::string(mode.direct) == "1");
    }

    static Values MakeValues(int round, int count) {
        constexpr size_t sizes[] = {7, 4097, 1048579, 2097155};
        Values values;
        for (int i = 0; i < count; ++i) {
            auto key = "tenant\x1f" + std::to_string(round) + "/" +
                       std::to_string(i) + std::string(i % 13, 'k');
            std::string data(sizes[i % 4], '\0');
            for (size_t j = 0; j < data.size(); ++j) {
                data[j] =
                    static_cast<char>((round * 31 + i * 17 + j * 13) % 251);
            }
            values.emplace(std::move(key), std::move(data));
        }
        return values;
    }

    static std::unordered_map<std::string, std::vector<Slice>> MakeBatch(
        Values& values) {
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (auto& [key, data] : values) {
            const size_t split = data.size() / 2;
            batch.emplace(key, std::vector<Slice>{
                                   {data.data(), split},
                                   {data.data() + split, 0},
                                   {data.data() + split, data.size() - split}});
        }
        return batch;
    }

    static void Verify(BucketStorageBackend& backend, const Values& values) {
        for (const auto& [key, expected] : values) {
            SCOPED_TRACE(key);
            // BatchLoad's direct read rounds both the offset and the end;
            // the caller supplies aligned storage with room for both edges.
            void* base = nullptr;
            ASSERT_EQ(posix_memalign(&base, 4096, expected.size() + 8192), 0);
            std::unique_ptr<void, void (*)(void*)> buffer(base, free);
            std::unordered_map<std::string, Slice> load{
                {key, {base, expected.size()}}};
            ASSERT_TRUE(backend.BatchLoad(load));
            ASSERT_EQ(load.at(key).size, expected.size());
            EXPECT_EQ(
                memcmp(load.at(key).ptr, expected.data(), expected.size()), 0);
        }
    }

    void VerifyLayout(const std::vector<std::string>& keys,
                      const std::vector<StorageObjectMetadata>& metadata,
                      const Values& values) {
        ASSERT_EQ(keys.size(), values.size());
        ASSERT_EQ(metadata.size(), keys.size());
        ASSERT_FALSE(keys.empty());
        int64_t logical_size = 0;
        std::string expected;
        for (size_t i = 0; i < keys.size(); ++i) {
            ASSERT_EQ(metadata[i].bucket_id, metadata.front().bucket_id);
            EXPECT_EQ(metadata[i].offset, logical_size);
            EXPECT_EQ(metadata[i].key_size, keys[i].size());
            EXPECT_EQ(metadata[i].data_size, values.at(keys[i]).size());
            expected += keys[i];
            expected += values.at(keys[i]);
            logical_size += keys[i].size() + values.at(keys[i]).size();
        }
        const auto stem = std::to_string(metadata.front().bucket_id);
        const auto bucket_path = path_ / (stem + ".bucket");
        const auto physical_size = DirectEnabled()
                                       ? (logical_size + 4095) / 4096 * 4096
                                       : logical_size;
        ASSERT_EQ(std::filesystem::file_size(bucket_path), physical_size);
        expected.resize(physical_size, '\0');
        std::ifstream input(bucket_path, std::ios::binary);
        std::string actual(physical_size, '?');
        input.read(actual.data(), actual.size());
        ASSERT_EQ(input.gcount(), physical_size);
        EXPECT_TRUE(actual == expected)
            << "bucket bytes or tail padding changed";

        const auto meta_path = path_ / (stem + ".meta");
        std::ifstream meta_input(meta_path, std::ios::binary);
        std::string encoded(std::filesystem::file_size(meta_path), '\0');
        meta_input.read(encoded.data(), encoded.size());
        ASSERT_EQ(meta_input.gcount(), encoded.size());
        BucketMetadata decoded;
        ASSERT_NO_THROW(struct_pb::from_pb(decoded, encoded));
        EXPECT_EQ(decoded.keys, keys);
        EXPECT_EQ(decoded.data_size, logical_size);
        ASSERT_EQ(decoded.metadatas.size(), metadata.size());
        for (size_t i = 0; i < metadata.size(); ++i) {
            EXPECT_EQ(decoded.metadatas[i].offset, metadata[i].offset);
            EXPECT_EQ(decoded.metadatas[i].key_size, metadata[i].key_size);
            EXPECT_EQ(decoded.metadatas[i].data_size, metadata[i].data_size);
        }
        std::string reencoded;
        struct_pb::to_pb(decoded, reencoded);
        EXPECT_EQ(encoded, reencoded)
            << ".meta must have its exact protobuf length";
    }
};

TEST(BucketDirectWriteConfigTest, RejectsUnsupportedModesBeforeCreatingFiles) {
    char directory[] = "/tmp/mooncake-bucket-mode-XXXXXX";
    ASSERT_NE(mkdtemp(directory), nullptr);
    const std::filesystem::path path = directory;
    FileStorageConfig file_config;
    file_config.storage_filepath = path.string();
    BucketBackendConfig bucket_config;
    for (const char* setting : {"invalid", "PACKED", "ALIGNED", ""}) {
        SCOPED_TRACE(setting);
        ScopedEnvVar env("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", setting);
        BucketStorageBackend backend(file_config, bucket_config);
        const auto result = backend.Init();
        EXPECT_FALSE(result);
        if (!result) {
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        }
        EXPECT_TRUE(std::filesystem::is_empty(path));
    }
    std::filesystem::remove_all(path);
}

TEST(BucketDirectWriteConfigTest, AcceptsAlignedAndRejectsItWithPacked) {
    char directory[] = "/tmp/mooncake-bucket-mode-XXXXXX";
    ASSERT_NE(mkdtemp(directory), nullptr);
    const std::filesystem::path path = directory;
    FileStorageConfig file_config;
    file_config.storage_filepath = path.string();
    {
        ScopedEnvVar env("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "aligned");
        BucketBackendConfig bucket_config =
            BucketBackendConfig::FromEnvironment().value();
        EXPECT_TRUE(bucket_config.aligned_direct_write);
        BucketStorageBackend backend(file_config, bucket_config);
        EXPECT_TRUE(backend.Init());
    }
    {
        // aligned_direct_write set in code while the variable selects packed.
        ScopedEnvVar env("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "packed");
        BucketBackendConfig bucket_config;
        bucket_config.aligned_direct_write = true;
        BucketStorageBackend backend(file_config, bucket_config);
        const auto result = backend.Init();
        EXPECT_FALSE(result);
        if (!result) {
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        }
    }
    std::filesystem::remove_all(path);
}

TEST_P(BucketDirectWriteTest, ConcurrentWritesRollbackAndRestartReadback) {
    file_config_.offload_write_workers = 4;
    bucket_config_.max_total_size = 512 * 1024 * 1024;
    Values committed;
    std::vector<std::string> rejected;
    auto verify_contents = [&](BucketStorageBackend& backend) {
        Verify(backend, committed);
        for (const auto& key : rejected)
            EXPECT_FALSE(backend.IsExist(key).value_or(true)) << key;
    };
    {
        BucketStorageBackend backend(file_config_, bucket_config_);
        ASSERT_TRUE(backend.Init());
        for (int round = 0; round < 3; ++round) {
            // Grow and reuse each worker's packing buffer, then fail datasync.
            std::vector<Values> values;
            for (int i = 0; i < 4; ++i)
                values.push_back(
                    MakeValues(round * 4 + i, round == 0 ? 32 : 4));
            std::barrier ready(4);
            const bool fail_sync = round == 2;
            const auto registration = [round](size_t i) {
                return round == 1 && i == 1 ? ErrorCode::RPC_FAIL
                                            : ErrorCode::OK;
            };
            backend.SetDatasyncFailureForTest(fail_sync);
            backend.ExecuteOffloadBatches(4, [&](size_t i) {
                ready.arrive_and_wait();
                auto batch = MakeBatch(values[i]);
                auto result = backend.BatchOffload(
                    batch, [&](const auto& keys, auto& metadata) {
                        EXPECT_FALSE(fail_sync);
                        VerifyLayout(keys, metadata, values[i]);
                        return registration(i);
                    });
                const auto expected =
                    fail_sync ? ErrorCode::FILE_WRITE_FAIL : registration(i);
                EXPECT_EQ(result.has_value(), expected == ErrorCode::OK);
                if (!result) {
                    EXPECT_EQ(result.error(), expected);
                }
                return true;
            });
            for (size_t i = 0; i < values.size(); ++i) {
                if (fail_sync || registration(i) != ErrorCode::OK) {
                    for (const auto& [key, _] : values[i])
                        rejected.push_back(key);
                } else {
                    committed.merge(values[i]);
                }
            }
            verify_contents(backend);
            size_t data_files = 0, meta_files = 0;
            for (const auto& entry :
                 std::filesystem::directory_iterator(path_)) {
                data_files += entry.path().extension() == ".bucket";
                meta_files += entry.path().extension() == ".meta";
            }
            EXPECT_EQ(data_files, round == 0 ? 4 : 7);
            EXPECT_EQ(meta_files, data_files);
        }
    }
    BucketStorageBackend recovered(file_config_, bucket_config_);
    ASSERT_TRUE(recovered.Init());
    verify_contents(recovered);
}

TEST_P(BucketDirectWriteTest, LayoutRollbackAndRestartReadback) {
    Values all_values;
    std::unordered_map<std::string, StorageObjectMetadata> committed;
    {
        BucketStorageBackend backend(file_config_, bucket_config_);
        ASSERT_TRUE(backend.Init());
        // Grow the thread-local buffer, then reuse it for a smaller bucket.
        // The middle bucket exceeds 16 MiB and crosses worker/iovec boundaries.
        for (int round = 0; round < 3; ++round) {
            auto values = MakeValues(round, round == 1 ? 32 : 4);
            auto batch = MakeBatch(values);
            std::vector<std::string> keys;
            std::vector<StorageObjectMetadata> metadata;
            auto result =
                backend.BatchOffload(batch, [&](const auto& k, auto& m) {
                    keys = k;
                    metadata = m;
                    return ErrorCode::OK;
                });
            ASSERT_TRUE(result);
            ASSERT_FALSE(metadata.empty());
            EXPECT_EQ(result.value(), metadata.front().bucket_id);
            std::vector<std::string> input_order;
            for (const auto& [key, slices] : batch) input_order.push_back(key);
            EXPECT_EQ(keys, input_order);
            VerifyLayout(keys, metadata, values);
            for (size_t i = 0; i < keys.size(); ++i)
                committed.emplace(keys[i], metadata[i]);
            all_values.merge(values);
        }
        Verify(backend, all_values);
        const auto files_before =
            std::distance(std::filesystem::directory_iterator(path_),
                          std::filesystem::directory_iterator{});
        Values failed{{"must-rollback", std::string(8193, 'z')}};
        auto failed_batch = MakeBatch(failed);
        auto failure = backend.BatchOffload(
            failed_batch,
            [](const auto&, auto&) { return ErrorCode::INTERNAL_ERROR; });
        ASSERT_FALSE(failure);
        EXPECT_EQ(failure.error(), ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(backend.IsExist("must-rollback").value_or(true));
        EXPECT_EQ(std::distance(std::filesystem::directory_iterator(path_),
                                std::filesystem::directory_iterator{}),
                  files_before);
        Verify(backend, all_values);

        backend.SetDatasyncFailureForTest(true);
        bool notified = false;
        auto sync_failure =
            backend.BatchOffload(failed_batch, [&](const auto&, auto&) {
                notified = true;
                return ErrorCode::OK;
            });
        ASSERT_FALSE(sync_failure);
        EXPECT_EQ(sync_failure.error(), ErrorCode::FILE_WRITE_FAIL);
        EXPECT_FALSE(notified);
        EXPECT_FALSE(backend.IsExist("must-rollback").value_or(true));
        EXPECT_EQ(std::distance(std::filesystem::directory_iterator(path_),
                                std::filesystem::directory_iterator{}),
                  files_before);
    }
    {
        ScopedEnvVar rollback_setting("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE",
                                      DirectEnabled() ? "false" : "true");
        BucketStorageBackend backend(file_config_, bucket_config_);
        ASSERT_TRUE(backend.Init());
        size_t scanned = 0;
        ASSERT_TRUE(backend.ScanMeta([&](const auto& keys, auto& metadata) {
            EXPECT_EQ(keys.size(), metadata.size());
            for (size_t i = 0; i < keys.size(); ++i) {
                EXPECT_TRUE(all_values.contains(keys[i]));
                const auto& original = committed.at(keys[i]);
                EXPECT_EQ(metadata[i].bucket_id, original.bucket_id);
                EXPECT_EQ(metadata[i].offset, original.offset);
                EXPECT_EQ(metadata[i].key_size, original.key_size);
                EXPECT_EQ(metadata[i].data_size, original.data_size);
            }
            scanned += keys.size();
            return ErrorCode::OK;
        }));
        EXPECT_EQ(scanned, all_values.size());
        EXPECT_FALSE(backend.IsExist("must-rollback").value_or(true));
        Verify(backend, all_values);
    }
}

TEST_P(BucketDirectWriteTest, ConcurrentWritersKeepSeparateBuffers) {
    BucketStorageBackend backend(file_config_, bucket_config_);
    ASSERT_TRUE(backend.Init());
    auto first = MakeValues(10, 32);
    auto second = MakeValues(11, 32);
    std::barrier start(2);
    auto write = [&](Values& values) {
        auto batch = MakeBatch(values);
        start.arrive_and_wait();
        return backend.BatchOffload(
            batch, [](const auto&, auto&) { return ErrorCode::OK; });
    };
    auto writer = std::async(std::launch::async, [&] { return write(first); });
    auto result = write(second);
    auto first_result = writer.get();
    ASSERT_TRUE(first_result);
    ASSERT_TRUE(result);
    EXPECT_NE(first_result.value(), result.value());
    Verify(backend, first);
    Verify(backend, second);
}

INSTANTIATE_TEST_SUITE_P(WriteModes, BucketDirectWriteTest,
                         ::testing::ValuesIn(WriteModes()));

TEST(BucketDirectReadTest, TryBatchLoadDirectAlignmentAndFallback) {
    const auto root =
        std::filesystem::temp_directory_path() /
        ("mooncake_bucket_direct_read_" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()));
    struct Cleanup {
        std::filesystem::path dir;
        ~Cleanup() { std::filesystem::remove_all(dir); }
    } cleanup{root};
    std::filesystem::create_directories(root);

    auto make_aligned_buf = [](size_t size) {
        void* raw = nullptr;
        EXPECT_EQ(posix_memalign(&raw, 4096, size), 0);
        return std::unique_ptr<char, decltype(&std::free)>(
            static_cast<char*>(raw), &std::free);
    };

    // 1. Aligned direct write + io_uring: aligned 4KiB reads succeed directly,
    //    while unaligned buffer pointers or unaligned value sizes fall back.
    {
        const auto dir = root / "aligned_uring";
        std::filesystem::create_directories(dir);
        FileStorageConfig file_cfg;
        file_cfg.storage_filepath = dir.string();
        file_cfg.storage_paths = {dir.string()};
        file_cfg.use_uring = true;
        BucketBackendConfig bucket_cfg;
        bucket_cfg.aligned_direct_write = true;

        BucketStorageBackend backend(file_cfg, bucket_cfg);
        ASSERT_TRUE(backend.Init());

        std::string aligned_val(8192, 'A');
        std::string odd_val(5000, 'B');
        std::unordered_map<std::string, std::vector<Slice>> batch{
            {"k_aligned", {Slice{aligned_val.data(), aligned_val.size()}}},
            {"k_odd", {Slice{odd_val.data(), odd_val.size()}}},
        };
        ASSERT_TRUE(backend.BatchOffload(
            batch, [](const auto&, auto&) { return ErrorCode::OK; }));

        // Aligned buffer + aligned size -> direct read succeeds.
        auto dst = make_aligned_buf(8192);
        std::memset(dst.get(), 0, 8192);
        std::unordered_map<std::string, Slice> direct_req{
            {"k_aligned", Slice{dst.get(), 8192}},
        };
        auto res = backend.TryBatchLoadDirect(direct_req);
#ifdef USE_URING
        ASSERT_TRUE(res.has_value());
        ASSERT_TRUE(res->has_value());
        EXPECT_EQ(std::string_view(dst.get(), 8192), aligned_val);
#else
        EXPECT_FALSE(res.has_value());
#endif

        // Unaligned destination pointer -> must decline (std::nullopt) when
        // USE_URING is enabled so O_DIRECT cannot overrun caller memory.
        auto oversz = make_aligned_buf(12288);
        std::memset(oversz.get(), 0x55, 12288);
        std::unordered_map<std::string, Slice> unaligned_ptr_req{
            {"k_aligned", Slice{oversz.get() + 17, 8192}},
        };
        auto res_unaligned_ptr = backend.TryBatchLoadDirect(unaligned_ptr_req);
        EXPECT_FALSE(res_unaligned_ptr.has_value());

        // Unaligned value size -> must decline under USE_URING.
        auto dst_odd = make_aligned_buf(8192);
        std::unordered_map<std::string, Slice> unaligned_sz_req{
            {"k_odd", Slice{dst_odd.get(), odd_val.size()}},
        };
        auto res_unaligned_sz = backend.TryBatchLoadDirect(unaligned_sz_req);
        EXPECT_FALSE(res_unaligned_sz.has_value());
    }

    // 2. Packed (non-aligned) bucket + io_uring: on-disk offset is not 4KiB
    //    aligned, so TryBatchLoadDirect must decline and fall back to staging.
    {
        const auto dir = root / "packed_uring";
        std::filesystem::create_directories(dir);
        FileStorageConfig file_cfg;
        file_cfg.storage_filepath = dir.string();
        file_cfg.storage_paths = {dir.string()};
        file_cfg.use_uring = true;
        BucketBackendConfig bucket_cfg;
        bucket_cfg.aligned_direct_write = false;

        BucketStorageBackend backend(file_cfg, bucket_cfg);
        ASSERT_TRUE(backend.Init());

        std::string val(8192, 'P');
        std::unordered_map<std::string, std::vector<Slice>> batch{
            {"k_packed", {Slice{val.data(), val.size()}}},
        };
        ASSERT_TRUE(backend.BatchOffload(
            batch, [](const auto&, auto&) { return ErrorCode::OK; }));

        auto dst = make_aligned_buf(8192);
        std::unordered_map<std::string, Slice> req{
            {"k_packed", Slice{dst.get(), 8192}},
        };
        auto res = backend.TryBatchLoadDirect(req);
        EXPECT_FALSE(res.has_value());
    }

    // 3. Buffered POSIX mode (use_uring=false): decline direct read so callers
    //    preserve PackedRead coalescing in staging.
    {
        const auto dir = root / "buffered_posix";
        std::filesystem::create_directories(dir);
        FileStorageConfig file_cfg;
        file_cfg.storage_filepath = dir.string();
        file_cfg.storage_paths = {dir.string()};
        file_cfg.use_uring = false;
        BucketBackendConfig bucket_cfg;
        bucket_cfg.aligned_direct_write = true;

        BucketStorageBackend backend(file_cfg, bucket_cfg);
        ASSERT_TRUE(backend.Init());

        std::string val(8192, 'B');
        std::unordered_map<std::string, std::vector<Slice>> batch{
            {"k_posix", {Slice{val.data(), val.size()}}},
        };
        ASSERT_TRUE(backend.BatchOffload(
            batch, [](const auto&, auto&) { return ErrorCode::OK; }));

        auto dst = make_aligned_buf(8192);
        std::unordered_map<std::string, Slice> req{
            {"k_posix", Slice{dst.get(), 8192}},
        };
        auto res = backend.TryBatchLoadDirect(req);
        EXPECT_FALSE(res.has_value());
    }
}

}  // namespace
}  // namespace mooncake::test
