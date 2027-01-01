#include <gtest/gtest.h>

#include "../src/ssd_prefetch_batch.h"

namespace mooncake {
TEST(SsdPrefetchBatchTest, ValidatesWorkerCount) {
    EXPECT_EQ(ParseSsdPrefetchWorkerCount("1"), 1u);
    EXPECT_EQ(ParseSsdPrefetchWorkerCount("16"), 16u);
    EXPECT_EQ(ParseSsdPrefetchWorkerCount("32"), 32u);
    for (const auto* value :
         {"", "0", "-1", "33", "4x", " 8", "999999999999999999999"}) {
        EXPECT_FALSE(ParseSsdPrefetchWorkerCount(value)) << value;
    }
}

TEST(SsdPrefetchBatchTest, OwnsEveryKeyExactlyOnceAcrossBatchBoundaries) {
    for (size_t n : {0, 1, 127, 128, 129, 3124, 6248}) {
        SCOPED_TRACE(n);
        std::vector<std::string> keys;
        for (size_t i = 0; i < n; ++i) keys.push_back(std::to_string(i));
        std::vector<std::vector<std::string>> jobs;
        SubmitSsdPrefetchBatches(std::move(keys), [&](auto batch) {
            jobs.push_back(std::move(batch));
        });
        ASSERT_EQ(jobs.size(), (n + 127) / 128);
        size_t next = 0;
        for (const auto& job : jobs) {
            ASSERT_FALSE(job.empty());
            ASSERT_LE(job.size(), 128u);
            for (const auto& key : job) EXPECT_EQ(key, std::to_string(next++));
        }
        EXPECT_EQ(next, n);
    }
}
}  // namespace mooncake
