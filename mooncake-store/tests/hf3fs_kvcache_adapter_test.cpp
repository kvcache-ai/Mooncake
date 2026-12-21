#include "storage/distributed/hf3fs_kvcache/hf3fs_kvcache_object_storage_adapter.h"

#include <cstring>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

class MemoryDriver final : public Hf3fsKvCacheDriver {
   public:
    tl::expected<void, ErrorCode> Init(
        const Hf3fsKvCacheOptions&) override {
        return {};
    }

    std::vector<tl::expected<void, ErrorCode>> Put(
        std::span<const Hf3fsKvCachePut> requests) override {
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            if (request.key.empty() || request.size == 0) {
                results.push_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
                continue;
            }
            std::string value(request.size, '\0');
            size_t copied = 0;
            bool ok = true;
            for (int i = 0; i < request.iovcnt; ++i) {
                if (request.iov[i].iov_len > value.size() - copied) {
                    ok = false;
                    break;
                }
                std::memcpy(value.data() + copied, request.iov[i].iov_base,
                            request.iov[i].iov_len);
                copied += request.iov[i].iov_len;
            }
            if (!ok || copied != request.size) {
                results.push_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
                continue;
            }
            values_[std::string(request.key)] = std::move(value);
            results.emplace_back();
        }
        return results;
    }

    std::vector<tl::expected<size_t, ErrorCode>> Get(
        std::span<const Hf3fsKvCacheGet> requests) override {
        std::vector<tl::expected<size_t, ErrorCode>> results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            auto it = values_.find(std::string(request.key));
            if (it == values_.end()) {
                results.push_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (mismatch_short_) {
                results.push_back(request.size == 0 ? 0 : request.size - 1);
                continue;
            }
            if (request.buffer == nullptr ||
                request.size != it->second.size()) {
                results.push_back(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
                continue;
            }
            std::memcpy(request.buffer, it->second.data(), request.size);
            results.push_back(request.size);
        }
        return results;
    }

    std::vector<tl::expected<bool, ErrorCode>> Exists(
        std::span<const std::string_view> keys) override {
        std::vector<tl::expected<bool, ErrorCode>> results;
        results.reserve(keys.size());
        for (const auto key : keys) {
            results.push_back(values_.contains(std::string(key)));
        }
        return results;
    }

    std::vector<tl::expected<void, ErrorCode>> Delete(
        std::span<const std::string_view> keys) override {
        std::vector<tl::expected<void, ErrorCode>> results(keys.size(), {});
        for (size_t i = 0; i < keys.size(); ++i) {
            values_.erase(std::string(keys[i]));
        }
        return results;
    }

    void SetShortRead(bool enabled) { mismatch_short_ = enabled; }

   private:
    std::map<std::string, std::string> values_;
    bool mismatch_short_ = false;
};

Hf3fsKvCacheOptions TestOptions() {
    Hf3fsKvCacheOptions options;
    options.launcher_path = "/tmp/hf3fs-kvcache-launcher.toml";
    options.table = "kv";
    options.buffer_bytes = 4096;
    options.buffers = 1;
    return options;
}

TEST(Hf3fsKvCacheAdapterTest, PutGetExistsDeleteAndBatch) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* raw = driver.get();
    Hf3fsKvCacheObjectStorageAdapter adapter(std::move(driver), TestOptions());
    ASSERT_TRUE(adapter.Init());
    EXPECT_STREQ(adapter.GetName(), "hf3fs-kvcache");

    const std::string binary("a\0b", 3);
    const std::string second = "second";
    iovec first_iov{const_cast<char*>(binary.data()), binary.size()};
    iovec second_iov{const_cast<char*>(second.data()), second.size()};
    const std::vector<ObjectPutRequest> puts{
        {binary, &first_iov, 1},
        {"", &second_iov, 1},
        {second, &second_iov, 1},
    };
    auto written = adapter.PutBatch(puts);
    ASSERT_EQ(written.size(), 3u);
    EXPECT_TRUE(written[0]);
    ASSERT_FALSE(written[1]);
    EXPECT_EQ(written[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(written[2]);

    std::string binary_out(binary.size(), '\0');
    std::string second_out(second.size(), '\0');
    auto read = adapter.GetBatch({
        {binary, binary_out.data(), binary_out.size()},
        {second, second_out.data(), second_out.size()},
    });
    ASSERT_EQ(read.size(), 2u);
    ASSERT_TRUE(read[0]);
    ASSERT_TRUE(read[1]);
    EXPECT_EQ(binary_out, binary);
    EXPECT_EQ(second_out, second);

    auto exists = adapter.Exists(binary);
    ASSERT_TRUE(exists);
    EXPECT_TRUE(*exists);
    auto missing = adapter.Exists("absent");
    ASSERT_TRUE(missing);
    EXPECT_FALSE(*missing);

    ASSERT_TRUE(adapter.Delete(binary));
    auto after = adapter.Exists(binary);
    ASSERT_TRUE(after);
    EXPECT_FALSE(*after);
    ASSERT_TRUE(adapter.Delete("absent"));

    raw->SetShortRead(true);
    std::string short_out(second.size(), '\0');
    auto mismatch = adapter.Get(second, short_out.data(), short_out.size());
    ASSERT_FALSE(mismatch);
    EXPECT_EQ(mismatch.error(), ErrorCode::FILE_READ_FAIL);

    auto listed = adapter.ListKeys();
    ASSERT_FALSE(listed);
    EXPECT_EQ(listed.error(), ErrorCode::NOT_SUPPORTED);
}

TEST(Hf3fsKvCacheAdapterTest, RejectsUseBeforeInit) {
    Hf3fsKvCacheObjectStorageAdapter adapter(std::make_unique<MemoryDriver>(),
                                             TestOptions());
    const char payload[] = "x";
    iovec iov{const_cast<char*>(payload), 1};
    auto put = adapter.PutV("k", &iov, 1);
    ASSERT_FALSE(put);
    EXPECT_EQ(put.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto exists = adapter.Exists("k");
    ASSERT_FALSE(exists);
    EXPECT_EQ(exists.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto empty = adapter.Exists("");
    ASSERT_FALSE(empty);
    EXPECT_EQ(empty.error(), ErrorCode::INVALID_PARAMS);
}

#if defined(MOONCAKE_HF3FS_KVCACHE_TEST_NO_SDK)
TEST(Hf3fsKvCacheAdapterTest, InitWithoutSdkIsUnsupported) {
    Hf3fsKvCacheObjectStorageAdapter adapter(TestOptions());
    auto init = adapter.Init();
    ASSERT_FALSE(init);
    EXPECT_EQ(init.error(), ErrorCode::NOT_SUPPORTED);
}
#endif

}  // namespace
}  // namespace mooncake
