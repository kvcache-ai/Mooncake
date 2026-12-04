#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "storage_backend.h"

namespace mooncake {
namespace fs = std::filesystem;

class BucketReclaimTest : public ::testing::Test {
   protected:
    void SetUp() override {
        data_path_ = (fs::current_path() / "bucket_reclaim_test_data").string();
        fs::remove_all(data_path_);
        fs::create_directories(data_path_);
        config_.storage_filepath = data_path_;
        Restart();
    }

    void TearDown() override {
        backend_.reset();
        fs::remove_all(data_path_);
    }

    void Restart(const BucketBackendConfig& bucket_config = {}) {
        backend_.reset();
        backend_ =
            std::make_unique<BucketStorageBackend>(config_, bucket_config);
        ASSERT_TRUE(backend_->Init());
    }

    int64_t Offload(const std::unordered_map<std::string, std::string>& kvs) {
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (const auto& [key, value] : kvs) {
            batch.emplace(
                key, std::vector<Slice>{
                         Slice{const_cast<char*>(value.data()), value.size()}});
        }
        auto result = backend_->BatchOffload(
            batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        EXPECT_TRUE(result.has_value());
        return result.value_or(-1);
    }

    std::optional<std::string> Load(const std::string& key, size_t size) {
        std::string buf(size, '\0');
        std::unordered_map<std::string, Slice> slices;
        slices.emplace(key, Slice{buf.data(), size});
        if (!backend_->BatchLoad(slices)) {
            return std::nullopt;
        }
        return buf;
    }

    // Keys BucketScan reports, with the bucket each is reported in.
    std::vector<std::pair<std::string, int64_t>> Scan() {
        std::vector<std::string> keys;
        std::vector<StorageObjectMetadata> metadatas;
        std::vector<int64_t> buckets;
        EXPECT_TRUE(backend_->BucketScan(0, keys, metadatas, buckets, 1000));
        std::vector<std::pair<std::string, int64_t>> scanned;
        for (size_t i = 0; i < keys.size(); ++i) {
            scanned.emplace_back(keys[i], metadatas[i].bucket_id);
        }
        std::sort(scanned.begin(), scanned.end());
        return scanned;
    }

    // Rewrites a bucket's files so creation-order listings meet them last.
    void RecreateFiles(int64_t bucket_id) const {
        for (const char* suffix : {".bucket", ".meta"}) {
            const std::string path =
                data_path_ + "/" + std::to_string(bucket_id) + suffix;
            fs::copy_file(path, path + ".tmp");
            fs::remove(path);
            fs::rename(path + ".tmp", path);
        }
    }

    std::string DataFile(int64_t bucket_id) const {
        return data_path_ + "/" + std::to_string(bucket_id) + ".bucket";
    }

    std::string data_path_;
    FileStorageConfig config_;
    std::unique_ptr<BucketStorageBackend> backend_;
};

TEST_F(BucketReclaimTest, PartiallyDeadBucketStays) {
    const std::string v1(4096, 'a'), v2(4096, 'b');
    const int64_t bucket_id = Offload({{"k1", v1}, {"k2", v2}});

    EXPECT_EQ(backend_->RemoveDeadBuckets({{bucket_id, {"k1"}}}), 0u);
    EXPECT_TRUE(fs::exists(DataFile(bucket_id)));
    EXPECT_EQ(Load("k1", v1.size()), v1);
    EXPECT_EQ(Load("k2", v2.size()), v2);
}

TEST_F(BucketReclaimTest, UnmappedKeyMapsToNewestCopy) {
    // Each key has a stale copy in a live bucket and a newer one in its own;
    // after a restart it must map to the newer copy in any listing order.
    constexpr int kKeys = 8;
    const std::string old_value(4096, 'o'), new_value(4096, 'n');
    std::vector<std::pair<std::string, int64_t>> expected;
    std::vector<int64_t> old_buckets;
    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "k" + std::to_string(i);
        const std::string live = "live" + std::to_string(i);
        const int64_t old_bucket =
            Offload({{key, old_value}, {live, old_value}});
        backend_->UnmapKeys({{old_bucket, {key}}});
        const int64_t new_bucket = Offload({{key, new_value}});
        ASSERT_GT(new_bucket, old_bucket);
        expected.emplace_back(key, new_bucket);
        expected.emplace_back(live, old_bucket);
        old_buckets.push_back(old_bucket);
    }
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(Scan(), expected);

    // Rewrite half the stale copies' files so neither creation order nor its
    // reverse meets the newest copy first by luck.
    backend_.reset();
    for (int i = 0; i < kKeys; i += 2) {
        RecreateFiles(old_buckets[i]);
    }
    Restart();
    EXPECT_EQ(Scan(), expected);
    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "k" + std::to_string(i);
        EXPECT_EQ(Load(key, new_value.size()), new_value) << key;
        // The stale copy does not keep its bucket alive.
        EXPECT_EQ(backend_->RemoveDeadBuckets(
                      {{old_buckets[i], {"live" + std::to_string(i)}}}),
                  1u);
        EXPECT_EQ(Load(key, new_value.size()), new_value) << key;
    }
}

TEST_F(BucketReclaimTest, RestartPreservesQuotaForShadowedKeys) {
    constexpr int kKeys = 8;
    const std::string old_value(4096, 'o');
    const std::string new_value(8192, 'n');
    std::vector<int64_t> old_buckets;

    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "k" + std::to_string(i);
        const std::string live = "live" + std::to_string(i);
        const int64_t old_bucket =
            Offload({{key, old_value}, {live, old_value}});
        backend_->UnmapKeys({{old_bucket, {key}}});
        const int64_t new_bucket = Offload({{key, new_value}});
        ASSERT_GT(new_bucket, old_bucket);
        old_buckets.push_back(old_bucket);
    }

    auto pre_restart_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(pre_restart_meta.has_value());
    const int64_t expected_total = pre_restart_meta->total_size;
    ASSERT_GT(expected_total, 0);

    // Rewrite half the stale buckets so recovery encounters both
    // older-before-newer and newer-before-older scan orders.
    backend_.reset();
    for (int i = 0; i < kKeys; i += 2) {
        RecreateFiles(old_buckets[i]);
    }
    Restart();

    auto post_restart_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(post_restart_meta.has_value());
    EXPECT_EQ(post_restart_meta->total_size, expected_total);

    backend_->RemoveAll();
    auto empty_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(empty_meta.has_value());
    EXPECT_EQ(empty_meta->total_size, 0);
}

TEST_F(BucketReclaimTest, RestartMultiDiskShadowedKeysPreservesPerDiskQuota) {
    const std::string dir0 = data_path_ + "/disk0";
    const std::string dir1 = data_path_ + "/disk1";
    fs::create_directories(dir0);
    fs::create_directories(dir1);

    const std::string old_value(6144, 'o');
    const std::string new_value(8192, 'n');

    config_.storage_filepath = dir0 + "," + dir1;
    BucketBackendConfig bucket_cfg;
    bucket_cfg.bucket_size_limit = 24 * 1024;
    bucket_cfg.max_total_size_per_disk = {64 * 1024, 64 * 1024};
    Restart(bucket_cfg);

    // Round-robin places old_bucket on dir0 and new_bucket on dir1.
    const int64_t old_bucket =
        Offload({{"k1", old_value}, {"live1", old_value}});
    backend_->UnmapKeys({{old_bucket, {"k1"}}});
    const int64_t new_bucket = Offload({{"k1", new_value}});
    ASSERT_GT(new_bucket, old_bucket);
    ASSERT_TRUE(fs::exists(dir0 + "/" + std::to_string(old_bucket) + ".meta"));
    ASSERT_TRUE(fs::exists(dir1 + "/" + std::to_string(new_bucket) + ".meta"));

    auto pre_restart_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(pre_restart_meta.has_value());
    const int64_t expected_total = pre_restart_meta->total_size;

    // Reverse disk scan order first: newer bucket (dir1) scanned before older
    // bucket (dir0).
    config_.storage_filepath = dir1 + "," + dir0;
    Restart(bucket_cfg);
    auto reversed_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(reversed_meta.has_value());
    EXPECT_EQ(reversed_meta->total_size, expected_total);

    // Original disk scan order: older bucket (dir0) scanned before newer bucket
    // (dir1), exercising cross-disk deduction when the newer bucket supersedes
    // the shadowed key.
    BucketBackendConfig tight_cfg;
    tight_cfg.bucket_size_limit = 12 * 1024;
    tight_cfg.max_total_size_per_disk = {12 * 1024, 12 * 1024};
    tight_cfg.eviction_policy = BucketEvictionPolicy::NONE;
    config_.storage_filepath = dir0 + "," + dir1;
    Restart(tight_cfg);
    auto forward_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(forward_meta.has_value());
    EXPECT_EQ(forward_meta->total_size, expected_total);

    backend_->RemoveAll();
    auto empty_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(empty_meta.has_value());
    EXPECT_EQ(empty_meta->total_size, 0);

    // With eviction disabled and a 12 KiB quota per disk, two 8 KiB writes can
    // only both succeed if neither disk retained leaked bytes from old_bucket.
    const std::string fresh_value(8192, 'f');
    ASSERT_GE(Offload({{"fresh0", fresh_value}}), 0);
    ASSERT_GE(Offload({{"fresh1", fresh_value}}), 0);
    EXPECT_EQ(Load("fresh0", fresh_value.size()), fresh_value);
    EXPECT_EQ(Load("fresh1", fresh_value.size()), fresh_value);
}

TEST_F(BucketReclaimTest, RestartedEmptyBackendAcceptsWritesUnderTightQuota) {
    BucketBackendConfig bucket_cfg;
    bucket_cfg.bucket_size_limit = 24 * 1024;
    bucket_cfg.max_total_size = 32 * 1024;
    bucket_cfg.eviction_policy = BucketEvictionPolicy::LRU;
    Restart(bucket_cfg);

    const std::string stale_value(4096, 's');
    const std::string small_value(2048, 'a');
    for (int i = 0; i < 4; ++i) {
        const std::string key = "k" + std::to_string(i);
        const std::string live = "live" + std::to_string(i);
        const int64_t old_bucket =
            Offload({{key, stale_value}, {live, small_value}});
        backend_->UnmapKeys({{old_bucket, {key}}});
        const int64_t new_bucket = Offload({{key, small_value}});
        ASSERT_GT(new_bucket, old_bucket);
    }

    Restart(bucket_cfg);
    backend_->RemoveAll();

    auto empty_meta = backend_->GetStoreMetadata();
    ASSERT_TRUE(empty_meta.has_value());
    EXPECT_EQ(empty_meta->total_size, 0);

    // A 20 KiB payload fits comfortably in the 32 KiB quota of an empty
    // backend, but fails if the 16 KiB of shadowed keys leaked across restart.
    const std::string fresh_value(20 * 1024, 'f');
    const int64_t fresh_bucket = Offload({{"fresh", fresh_value}});
    ASSERT_GE(fresh_bucket, 0);
    EXPECT_EQ(Load("fresh", fresh_value.size()), fresh_value);
}

}  // namespace mooncake
